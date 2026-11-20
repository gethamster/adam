//! Dispatching and settling one owner-scoped agent invocation
//! (`execution/tools/subagent/invoke-step.ts`).

use std::sync::Arc;

use adam_channel::runtime::Runtime;
use adam_context::ContextContainer;
use adam_harness::handles::query::read_agent_handles;
use adam_harness::handles::store::{
    AgentHandle, AgentHandleStoreCommand, AgentHandleStoreCommandResult, ExpectedTarget,
};
use adam_harness::handles::transitions::{
    abandon_agent_invocation_owners, apply_task_agent_handle_command,
};
use adam_harness::proxy_input_requests::{
    clear_proxy_input_requests_for_child, clear_proxy_input_requests_for_task,
};
use adam_harness::turn_tag_state::{
    ChildReservationKind, TokenUsageDelta, accumulate_session_usage, get_turn_usage_state,
    release_child_allowance, reserve_child_allowance, set_turn_usage_state,
};
use adam_harness::types::HarnessSession;
use adam_protocol::JsonObject;
use adam_protocol::activity::ActivityWorkIdentityV1;
use adam_protocol::stable_workflow_names::workflow_entry_workflow_id;
use adam_protocol::{
    ActivityObserverConfig, AgentTurnOutcome, AgentTurnResult, JsonValue, StreamEventBody,
    SubagentCalledInput, SubagentChildResult, SubagentCompletedData, SubagentDispatchFailure,
    SubagentRemoteInfo, create_subagent_called_event,
};
use adam_runtime::runtime_context_keys::CompiledBundle;
use adam_tasks::workflow_tool_runs::{
    TaskAgentDispatchContext, find_background_workflow_tool_run, read_workflow_task_view,
};

use crate::agent_handle_errors::{
    AGENT_BUSY, AGENT_MISMATCH, AGENT_UNREACHABLE, LOCAL_ALLOWANCE_UNAVAILABLE,
    format_agent_busy_message,
};
use crate::handle_dispatch::{
    AgentReplyTarget, DispatchOutcome, DispatchToClaimedAgentAddress, create_agent_error_result,
    dispatch_to_claimed_agent_address,
};
use crate::http::RemoteHttp;
use crate::token_budget::{forget_funded_call, record_funded_call};
use crate::tool::read_dispatch_action;
use crate::tools::invoke_preparation::OwnerAgentDispatchPlanEntry;
use crate::tools::receipt_identity::{StartOperationMint, mint_start_operation};

/// What one owner-scoped dispatch produced.
#[derive(Clone, Debug, PartialEq)]
pub enum AgentInvocationDispatchResult {
    Dispatched {
        agent_id: String,
        event: StreamEventBody,
        session: HarnessSession,
    },
    Failed {
        result: SubagentDispatchFailure,
        session: HarnessSession,
    },
    /// The owning task was never admitted (or already settled); nothing was dispatched.
    NotAdmitted { session: HarnessSession },
}

/// The claimed handle a `claim`/`confirm` command produced, when it produced one.
fn read_claimed_handle(result: &AgentHandleStoreCommandResult) -> Option<AgentHandle> {
    match result {
        AgentHandleStoreCommandResult::Ready {
            handle: Some(handle @ AgentHandle::Claimed { .. }),
        } => Some(handle.clone()),
        _ => None,
    }
}

/// Projects a failed `claim` into the model-visible error the owner reports.
pub fn create_task_claim_error(
    action: &adam_protocol::RuntimeAgentDispatchRequest,
    agent_id: &str,
    result: &AgentHandleStoreCommandResult,
) -> SubagentDispatchFailure {
    match result {
        AgentHandleStoreCommandResult::Mismatch { .. } => create_agent_error_result(
            action,
            AGENT_MISMATCH,
            &format!(
                "Agent \"{agent_id}\" no longer matches this subagent definition. Start a new agent instead."
            ),
        ),
        AgentHandleStoreCommandResult::Busy { handle } => create_agent_error_result(
            action,
            AGENT_BUSY,
            &format_agent_busy_message(
                agent_id,
                &handle.identity().name,
                match handle {
                    AgentHandle::Reserved { owner_id, .. }
                    | AgentHandle::Claimed { owner_id, .. } => Some(owner_id.as_str()),
                    _ => None,
                },
            ),
        ),
        _ => create_agent_error_result(
            action,
            AGENT_UNREACHABLE,
            &format!("Agent with id \"{agent_id}\" is no longer reachable."),
        ),
    }
}

/// The work identity a task-owned invocation reports its child's activity under
/// (`dispatchTaskAgentInvocationStep`): the recorded `activityWorkIdentity` of the background task
/// that owns the invocation, when that task is a generated subagent task. Authored background
/// workflows' nested agents report under their own derived child identity instead.
pub fn task_activity_work_identity(
    session: &HarnessSession,
    task_id: Option<&str>,
) -> Option<ActivityWorkIdentityV1> {
    let entry = find_background_workflow_tool_run(session.state.as_ref(), task_id?)
        .ok()
        .flatten()?;
    if entry.task.metadata.kind != "subagent" {
        return None;
    }
    entry.task.activity_work_identity
}

/// Whether a task-owned invocation may dispatch, and the creator snapshot it plans under
/// (`dispatchTaskAgentInvocationStep`).
#[derive(Clone, Debug, PartialEq)]
pub enum TaskAgentInvocationAdmission {
    /// The owning task is no longer indexed, or already recorded its outcome.
    NotAdmitted,
    Admitted {
        /// The receiving context with the task's captured dispatch context applied; `None` when
        /// the invocation is not task-owned (plan under the receiving context itself).
        planning_context: Option<JsonObject>,
        /// The task's recorded work identity, for a generated subagent task.
        activity_work_identity: Option<ActivityWorkIdentityV1>,
    },
}

/// Admits one invocation owned by `task_id` (`dispatchTaskAgentInvocationStep`): the invocation
/// plans under the auth and dynamic subagent selections the task captured at creation, never the
/// receiving turn's. A registry entry that cannot be read (for instance one missing its creator
/// context) fails before anything is dispatched.
pub fn admit_task_agent_invocation(
    session: &HarnessSession,
    task_id: Option<&str>,
    serialized_context: &JsonObject,
) -> Result<TaskAgentInvocationAdmission, String> {
    let Some(task_id) = task_id else {
        return Ok(TaskAgentInvocationAdmission::Admitted {
            planning_context: None,
            activity_work_identity: None,
        });
    };
    let Some(entry) = find_background_workflow_tool_run(session.state.as_ref(), task_id)
        .map_err(|error| error.to_string())?
    else {
        return Ok(TaskAgentInvocationAdmission::NotAdmitted);
    };
    if read_workflow_task_view(&entry.task)
        .map_err(|error| error.to_string())?
        .is_some()
    {
        return Ok(TaskAgentInvocationAdmission::NotAdmitted);
    }
    let activity_work_identity = if entry.task.metadata.kind == "subagent" {
        entry.task.activity_work_identity.clone()
    } else {
        None
    };
    Ok(TaskAgentInvocationAdmission::Admitted {
        planning_context: Some(apply_task_dispatch_context(
            serialized_context,
            &entry.task.dispatch_context,
        )?),
        activity_work_identity,
    })
}

/// Overlays a task's captured dispatch context on the receiving context
/// (`applyTaskDispatchContext`).
pub fn apply_task_dispatch_context(
    parent: &JsonObject,
    task: &TaskAgentDispatchContext,
) -> Result<JsonObject, String> {
    let mut context = parent.clone();
    adam_runtime::lifecycles::resolve_context::apply_dynamic_evaluation_state_to_serialized(
        &mut context,
        task.dynamic_evaluation_state.as_ref(),
    )
    .map_err(|_| "The task's opening dynamic observations could not be verified.".to_string())?;
    let to_json = |value: &Option<adam_protocol::SessionAuthContext>| {
        serde_json::to_value(value).unwrap_or(JsonValue::Null)
    };
    context.insert(
        adam_context::keys::AUTH_KEY.name().to_string(),
        to_json(&task.auth.current),
    );
    context.insert(
        adam_context::keys::INITIATOR_AUTH_KEY.name().to_string(),
        to_json(&task.auth.initiator),
    );
    for (key, value) in [
        (
            adam_context::keys::SESSION_DYNAMIC_SUBAGENT_SELECTIONS_KEY.name(),
            &task.session_dynamic_subagent_selections,
        ),
        (
            adam_context::keys::TURN_DYNAMIC_SUBAGENT_SELECTIONS_KEY.name(),
            &task.turn_dynamic_subagent_selections,
        ),
    ] {
        match value {
            None => {
                context.remove(key);
            }
            Some(value) => {
                context.insert(key.to_string(), JsonValue::Object(value.clone()));
            }
        }
    }
    Ok(context)
}

/// The observer a task-owned child reports to (`dispatchAgentInvocation`'s
/// `taskActivityObserver`): the parent's observer sink, bound to the task's own work identity.
/// `None` unless the parent is observed *and* the task recorded a work identity.
pub fn task_activity_observer(
    activity_observer: Option<&ActivityObserverConfig>,
    activity_work_identity: Option<&ActivityWorkIdentityV1>,
) -> Option<ActivityObserverConfig> {
    Some(ActivityObserverConfig {
        sink: activity_observer?.sink.clone(),
        work_identity: Some(activity_work_identity?.clone()),
    })
}

/// Everything one owner-scoped dispatch needs.
pub struct DispatchAgentInvocation<'a> {
    /// The owning task's recorded work identity ([`task_activity_work_identity`]); the dispatch
    /// binds it to the parent's observer sink for the child it reaches.
    pub activity_work_identity: Option<ActivityWorkIdentityV1>,
    pub bundle: &'a CompiledBundle,
    pub ctx: &'a ContextContainer,
    pub callback_base_url: Option<&'a str>,
    pub entry: OwnerAgentDispatchPlanEntry,
    pub owner_id: &'a str,
    pub reply_to: &'a str,
    pub session: HarnessSession,
    pub session_id: &'a str,
    pub turn_id: &'a str,
    pub sequence: u64,
    pub task_id: Option<String>,
    pub local_runtime: Arc<dyn Runtime>,
    pub http: &'a dyn RemoteHttp,
    pub child_bindings: Option<&'a crate::ChildBindingLog>,
    /// The share of the parent's unreserved quota a fresh local child is started with and that
    /// stays reserved while its handle is live; `None` starts without a reservation.
    pub allowance: Option<adam_protocol::RunSessionLimits>,
    /// Starts one fresh child; supplied by the caller because it needs run-input material the
    /// step assembles (`startSubagent`).
    pub start: Box<
        dyn for<'s> FnOnce(
                &'s crate::tools::start::SubagentStartTarget,
                HarnessSession,
                StartOperationMint,
            ) -> adam_definitions::BoxFuture<'s, DispatchOutcome>
            + Send
            + 'a,
    >,
}

/// Dispatches one owner-scoped local or remote agent invocation.
pub async fn dispatch_agent_invocation(
    input: DispatchAgentInvocation<'_>,
) -> AgentInvocationDispatchResult {
    let DispatchAgentInvocation {
        activity_work_identity,
        bundle,
        ctx,
        callback_base_url,
        entry,
        owner_id,
        reply_to,
        mut session,
        session_id,
        turn_id,
        sequence,
        task_id,
        local_runtime,
        http,
        child_bindings,
        allowance,
        start,
        ..
    } = input;

    let (action, resume) = match &entry {
        OwnerAgentDispatchPlanEntry::Reject { result } => {
            return AgentInvocationDispatchResult::Failed {
                result: result.clone(),
                session,
            };
        }
        OwnerAgentDispatchPlanEntry::Resume {
            action, agent_id, ..
        } => (action.clone(), Some(agent_id.clone())),
        OwnerAgentDispatchPlanEntry::Start { target } => (target.action().clone(), None),
    };
    let task_activity_observer = {
        use adam_context::ContextReaderExt;
        task_activity_observer(
            ctx.get(&adam_context::keys::ACTIVITY_OBSERVER_KEY),
            activity_work_identity.as_ref(),
        )
    };
    let (call_id, node_id, delegation_name, _) = read_dispatch_action(&action);
    let (call_id, node_id, delegation_name) = (
        call_id.to_string(),
        node_id.to_string(),
        delegation_name.to_string(),
    );

    let apply = |session: &HarnessSession,
                 command: AgentHandleStoreCommand|
     -> (AgentHandleStoreCommandResult, HarnessSession) {
        match apply_task_agent_handle_command(session, &command) {
            Ok(applied) => applied,
            Err(_) => (AgentHandleStoreCommandResult::Unknown, session.clone()),
        }
    };

    let (outcome, agent_id) = match (&entry, resume) {
        (OwnerAgentDispatchPlanEntry::Resume { .. }, Some(agent_id)) => {
            let remote = matches!(
                action,
                adam_protocol::RuntimeAgentDispatchRequest::RemoteAgentCall { .. }
            );
            let allowance = match local_allowance(allowance.as_ref(), !remote, &action) {
                Ok(allowance) => allowance,
                Err(result) => return AgentInvocationDispatchResult::Failed { result, session },
            };
            let existing = read_agent_handles(session.state.as_ref())
                .into_iter()
                .find(|handle| {
                    matches!(
                        handle,
                        AgentHandle::Claimed { owner_id: owner, call_id: handle_call, identity, .. }
                            if owner == owner_id
                                && handle_call.as_deref() == Some(call_id.as_str())
                                && identity.id == agent_id
                    )
                });
            let claimed = match existing {
                Some(handle) => handle,
                None => {
                    let operation_id =
                        adam_harness::handles::operation_id::derive_agent_operation_id(
                            &call_id, session_id, turn_id,
                        );
                    let (result, next) = apply(
                        &session,
                        AgentHandleStoreCommand::Claim {
                            agent_id: agent_id.clone(),
                            expected_target: if remote {
                                ExpectedTarget::Remote
                            } else {
                                ExpectedTarget::Local
                            },
                            call_id: Some(call_id.clone()),
                            invoked_name: delegation_name.clone(),
                            operation_id,
                            owner_id: owner_id.to_string(),
                        },
                    );
                    session = next;
                    match read_claimed_handle(&result) {
                        Some(handle @ AgentHandle::Claimed { .. }) => {
                            // A resumed local child holds a fresh share of the unreserved quota
                            // for this invocation, delivered to it as its first top-up.
                            if let (
                                Some(amounts),
                                AgentHandle::Claimed {
                                    operation_id,
                                    address,
                                    ..
                                },
                            ) = (&allowance, &handle)
                            {
                                session = reserve_child_allowance(
                                    &session,
                                    operation_id,
                                    amounts,
                                    ChildReservationKind::Resume,
                                );
                                session = record_funded_call(
                                    &session,
                                    operation_id,
                                    &call_id,
                                    address.session_id(),
                                );
                            }
                            handle
                        }
                        _ => {
                            return AgentInvocationDispatchResult::Failed {
                                result: create_task_claim_error(&action, &agent_id, &result),
                                session,
                            };
                        }
                    }
                }
            };
            let outcome = dispatch_to_claimed_agent_address(DispatchToClaimedAgentAddress {
                parent_position: crate::invocation::native_parent_position(
                    &session,
                    Some(owner_id),
                    turn_id,
                    sequence,
                ),
                activity_observer: task_activity_observer.clone(),
                action: &action,
                auth: {
                    use adam_context::ContextReaderExt;
                    ctx.get(&adam_context::keys::AUTH_KEY).cloned().flatten()
                },
                registry: bundle.subagent_registry(),
                child_bindings,
                bundle: Some(bundle.as_ref()),
                current_session: session.clone(),
                handle: &claimed,
                reply: AgentReplyTarget::Reply {
                    parent_token: reply_to.to_string(),
                    task_id: task_id.clone(),
                },
                local_runtime,
                http,
            })
            .await;
            if let DispatchOutcome::Error {
                delivery_permanent: Some(true),
                ..
            } = &outcome
            {
                let (_, next) = apply(
                    &session,
                    AgentHandleStoreCommand::Remove {
                        agent_id: agent_id.clone(),
                        owner_id: owner_id.to_string(),
                    },
                );
                session = next;
            }
            (outcome, claimed.identity().id.clone())
        }
        (OwnerAgentDispatchPlanEntry::Start { target }, _) => {
            let local = matches!(
                target,
                crate::tools::start::SubagentStartTarget::Local { .. }
            );
            let allowance = match local_allowance(allowance.as_ref(), local, &action) {
                Ok(allowance) => allowance,
                Err(result) => return AgentInvocationDispatchResult::Failed { result, session },
            };
            let reserved: Vec<AgentHandle> = read_agent_handles(session.state.as_ref())
                .into_iter()
                .filter(|handle| {
                    matches!(
                        handle,
                        AgentHandle::Reserved { owner_id: owner, call_id: handle_call, identity, .. }
                            if owner == owner_id
                                && handle_call.as_deref() == Some(call_id.as_str())
                                && identity.name == delegation_name
                                && identity.node_id == node_id
                    )
                })
                .collect();
            let mut start_mint = match reserved.as_slice() {
                [
                    AgentHandle::Reserved {
                        identity,
                        operation_id,
                        ..
                    },
                ] => StartOperationMint {
                    identity: identity.clone(),
                    operation: adam_harness::handles::store::AgentOperation::Start {
                        id: operation_id.clone(),
                        call_id: call_id.clone(),
                        parent_turn_id: turn_id.to_string(),
                    },
                },
                [] => {
                    mint_start_operation(&call_id, &delegation_name, &node_id, session_id, turn_id)
                }
                _ => {
                    return AgentInvocationDispatchResult::Failed {
                        result: create_agent_error_result(
                            &action,
                            AGENT_UNREACHABLE,
                            &format!(
                                "Invocation owner \"{owner_id}\" has multiple reservations for \"{call_id}\"."
                            ),
                        ),
                        session,
                    };
                }
            };
            if reserved.is_empty() {
                if let crate::tools::start::SubagentStartTarget::Remote {
                    dynamic_remote_agent: None,
                    ..
                } = target
                {
                    // Only a fresh owner reservation may establish that no dispatch has occurred.
                    // Existing reservations without this record may predate the dispatch barrier.
                    let prepared = async {
                        let bindings = child_bindings.ok_or_else(crate::child_binding::invalid)?;
                        let callback =
                            callback_base_url.ok_or_else(crate::child_binding::invalid)?;
                        let remote = crate::remote_dispatch::resolve_remote_agent_for_action(
                            bundle.subagent_registry(),
                            &node_id,
                            &delegation_name,
                        )
                        .map_err(|_| crate::child_binding::invalid())?;
                        bindings
                            .prepare_static(&start_mint, owner_id, &remote, callback)
                            .await
                    }
                    .await;
                    match prepared {
                        Ok(original) => start_mint = original,
                        Err(_) => {
                            return AgentInvocationDispatchResult::Failed {
                                result: create_agent_error_result(
                                    &action,
                                    AGENT_UNREACHABLE,
                                    "The authored remote start could not be durably prepared.",
                                ),
                                session,
                            };
                        }
                    }
                }
                let (result, next) = apply(
                    &session,
                    AgentHandleStoreCommand::Reserve {
                        identity: start_mint.identity.clone(),
                        operation_id: start_mint.operation_id().to_string(),
                        call_id: Some(call_id.clone()),
                        owner_id: owner_id.to_string(),
                    },
                );
                session = next;
                if !matches!(result, AgentHandleStoreCommandResult::Ready { .. }) {
                    return AgentInvocationDispatchResult::Failed {
                        result: create_agent_error_result(
                            &action,
                            AGENT_UNREACHABLE,
                            &format!(
                                "Agent handle store rejected start operation \"{}\".",
                                start_mint.operation_id()
                            ),
                        ),
                        session,
                    };
                }
            }
            let agent_id = start_mint.identity.id.clone();
            let outcome = start(target, session.clone(), start_mint.clone()).await;
            session = outcome.session().clone();
            match &outcome {
                DispatchOutcome::Error {
                    delivery_ambiguous: Some(true),
                    ..
                } => {
                    // The private start barrier may have reached HTTP; keep this exact reservation.
                }
                DispatchOutcome::Error { .. } => {
                    let (_, next) = apply(
                        &session,
                        AgentHandleStoreCommand::Remove {
                            agent_id: agent_id.clone(),
                            owner_id: owner_id.to_string(),
                        },
                    );
                    session = next;
                }
                DispatchOutcome::Called { address, .. } => {
                    let (result, next) = apply(
                        &session,
                        AgentHandleStoreCommand::Confirm {
                            address: address.clone(),
                            operation_id: start_mint.operation_id().to_string(),
                            owner_id: owner_id.to_string(),
                        },
                    );
                    session = next;
                    if let Some(amounts) = &allowance {
                        session = reserve_child_allowance(
                            &session,
                            start_mint.operation_id(),
                            amounts,
                            ChildReservationKind::Admission,
                        );
                        session = record_funded_call(
                            &session,
                            start_mint.operation_id(),
                            &call_id,
                            address.session_id(),
                        );
                    }
                    if read_claimed_handle(&result).is_none() {
                        return AgentInvocationDispatchResult::Failed {
                            result: create_agent_error_result(
                                &action,
                                AGENT_UNREACHABLE,
                                &format!(
                                    "Agent handle store could not confirm start operation \"{}\".",
                                    start_mint.operation_id()
                                ),
                            ),
                            session,
                        };
                    }
                }
            }
            (outcome, agent_id)
        }
        _ => unreachable!("reject was handled above"),
    };

    let (address, event_call_id, name, tool_name) = match outcome {
        DispatchOutcome::Error { result, .. } => {
            return AgentInvocationDispatchResult::Failed { result, session };
        }
        DispatchOutcome::Called {
            address,
            call_id,
            name,
            tool_name,
            ..
        } => (address, call_id, name, tool_name),
    };

    let remote = match &address {
        adam_harness::handles::store::AgentAddress::Remote {
            url,
            credential_resolver,
            ..
        } => Some(SubagentRemoteInfo {
            resolver_id: credential_resolver
                .as_ref()
                .and_then(|resolver| resolver.resolver_id.clone()),
            url: url.clone(),
        }),
        _ => None,
    };
    let event = create_subagent_called_event(SubagentCalledInput {
        agent_id: Some(agent_id.clone()),
        call_id: event_call_id,
        child_session_id: address.session_id().to_string(),
        session_id: session_id.to_string(),
        sequence,
        name,
        remote,
        tool_name,
        turn_id: turn_id.to_string(),
        workflow_id: workflow_entry_workflow_id(),
    });
    AgentInvocationDispatchResult::Dispatched {
        agent_id,
        event,
        session,
    }
}

/// The reservable share a local invocation starts or resumes on; `Err` refuses an exhausted share.
fn local_allowance(
    allowance: Option<&adam_protocol::RunSessionLimits>,
    local: bool,
    action: &adam_protocol::RuntimeAgentDispatchRequest,
) -> Result<
    Option<adam_harness::session_usage_limits::SessionRuntimeUsageLimits>,
    SubagentDispatchFailure,
> {
    let Some(share) = allowance.filter(|_| local) else {
        return Ok(None);
    };
    crate::token_budget::allowance_amounts(share)
        .map(Some)
        .ok_or_else(|| {
            create_agent_error_result(
                action,
                LOCAL_ALLOWANCE_UNAVAILABLE,
                "This invocation was not started: no unreserved local allowance is available.",
            )
        })
}

/// What one owner-scoped settlement produced.
#[derive(Clone, Debug, PartialEq)]
pub struct SettledTaskAgentInvocation {
    pub settled: bool,
    pub completion: Option<StreamEventBody>,
    pub session: HarnessSession,
}

/// Applies an owner-scoped child settlement to the parent session's canonical state.
pub fn settle_task_agent_invocation(
    owner_id: &str,
    result: &SubagentChildResult,
    session: &HarnessSession,
    task_id: Option<&str>,
) -> SettledTaskAgentInvocation {
    let handles = read_agent_handles(session.state.as_ref());
    let Some(handle) = handles.iter().find(|candidate| {
        matches!(
            candidate,
            AgentHandle::Claimed { owner_id: owner, call_id, .. }
                if owner == owner_id && call_id.as_deref() == Some(result.call_id.as_str())
        )
    }) else {
        return SettledTaskAgentInvocation {
            settled: false,
            completion: None,
            session: session.clone(),
        };
    };
    let (identity, address, operation_id) = match handle {
        AgentHandle::Claimed {
            identity,
            address,
            operation_id,
            ..
        } => (identity.clone(), address.clone(), operation_id.clone()),
        _ => unreachable!("matched claimed above"),
    };

    let next_handles: Vec<AgentHandle> = if result.outcome.is_terminal() {
        handles
            .iter()
            .filter(|candidate| *candidate != handle)
            .cloned()
            .collect()
    } else {
        handles
            .iter()
            .map(|candidate| {
                if candidate != handle {
                    return candidate.clone();
                }
                match result.outcome.result() {
                    AgentTurnResult::Cancelled => AgentHandle::Parked {
                        identity: identity.clone(),
                        address: address.clone(),
                        last_status: "(cancelled)".to_string(),
                    },
                    _ => AgentHandle::Available {
                        identity: identity.clone(),
                        address: address.clone(),
                    },
                }
            })
            .collect()
    };
    let mut next = match adam_harness::handles::store::write_handles(session, next_handles) {
        Ok(next) => next,
        Err(_) => session.clone(),
    };

    if result.outcome.is_terminal() || matches!(result.outcome.result(), AgentTurnResult::Cancelled)
    {
        next = adam_harness::proxy_input_requests::clear_remote_interaction_requests_for_call(
            &next,
            address.session_id(),
            &result.call_id,
        );
    }
    if result.outcome.is_terminal() {
        next = match task_id {
            None => match address.continuation_token() {
                Some(token) => clear_proxy_input_requests_for_child(&next, token),
                None => next,
            },
            Some(task_id) => clear_proxy_input_requests_for_task(&next, task_id),
        };
    }

    // Actual usage replaces the reservation in the same transition.
    next = release_child_allowance(&next, &operation_id);
    next = forget_funded_call(&next, &operation_id);
    let accumulated = accumulate_session_usage(
        get_turn_usage_state(next.state.as_ref()).as_ref(),
        &TokenUsageDelta::from_token_usage(result.outcome.usage_delta()),
    );
    next = set_turn_usage_state(&next, &accumulated);

    // A generated subagent task completes when the parent records its task outcome. Nested agents
    // inside authored background workflows settle independently of that task.
    let is_task_agent = task_id
        .and_then(|task_id| find_background_workflow_tool_run(next.state.as_ref(), task_id).ok())
        .flatten()
        .is_some_and(|entry| {
            entry.task.metadata.kind == "subagent" && entry.call_id == result.call_id
        });
    let completion = match (result.outcome.result(), is_task_agent) {
        (AgentTurnResult::Succeeded { .. }, false) => {
            Some(StreamEventBody::SubagentCompleted(SubagentCompletedData {
                background_task: None,
                call_id: result.call_id.clone(),
                subagent_name: result.subagent_name.clone(),
                output: match &result.output {
                    JsonValue::String(text) => text.clone(),
                    other => serde_json::to_string(other).unwrap_or_default(),
                },
            }))
        }
        _ => None,
    };

    SettledTaskAgentInvocation {
        settled: true,
        completion,
        session: next,
    }
}

/// Releases any child leases still owned by a completed workflow-tool run.
pub fn release_agent_invocation_owner(
    owner_id: &str,
    session: &HarnessSession,
    cancelled: bool,
) -> HarnessSession {
    let result = if cancelled {
        abandon_agent_invocation_owners(
            session,
            &std::collections::HashSet::from([owner_id.to_string()]),
        )
    } else {
        apply_task_agent_handle_command(
            session,
            &AgentHandleStoreCommand::ReleaseOwner {
                owner_id: owner_id.to_string(),
            },
        )
        .map(|(_, session)| session)
    };
    result.unwrap_or_else(|_| session.clone())
}

/// The turn outcome an agent settlement carries, re-exported so callers do not import the
/// protocol crate for a match arm.
pub use adam_protocol::AgentTurnOutcome as SettlementOutcome;

const _: fn() = || {
    // The settlement path relies on `AgentTurnOutcome` staying a two-arm enum.
    fn assert(outcome: &AgentTurnOutcome) {
        match outcome {
            AgentTurnOutcome::Parked { .. } | AgentTurnOutcome::Terminal { .. } => {}
        }
    }
    let _ = assert;
};

#[cfg(test)]
#[path = "invoke_step_eve_tests.rs"]
mod eve_tests;

#[cfg(test)]
mod tests {
    //! Port of `execution/tools/subagent/invoke-step.test.ts` (the settlement half).

    use super::*;
    use adam_harness::handles::query::read_agent_handles;
    use adam_harness::handles::store::{AgentIdentity, write_handles};
    use adam_protocol::{AgentTurnResult, TokenUsage};
    use serde_json::json;

    fn identity() -> AgentIdentity {
        AgentIdentity {
            id: "ag_writer:abc".into(),
            name: "writer".into(),
            node_id: "node-1".into(),
        }
    }

    fn address() -> adam_harness::handles::store::AgentAddress {
        adam_harness::handles::store::AgentAddress::Local {
            session_id: "child-1".into(),
            continuation_token: "subagent:parent:call-1".into(),
        }
    }

    fn claimed_session(owner_id: &str) -> HarnessSession {
        let session = HarnessSession {
            continuation_token: "http:parent".into(),
            session_id: "parent-session".into(),
            ..Default::default()
        };
        write_handles(
            &session,
            vec![AgentHandle::Claimed {
                identity: identity(),
                operation_id: "op-1".into(),
                call_id: Some("call-1".into()),
                address: address(),
                owner_id: owner_id.into(),
            }],
        )
        .expect("handles")
    }

    fn child_result(outcome: AgentTurnOutcome, output: JsonValue) -> SubagentChildResult {
        SubagentChildResult {
            background_task: None,
            call_id: "call-1".into(),
            is_error: None,
            kind: Default::default(),
            origin: Default::default(),
            outcome,
            output,
            subagent_name: "writer".into(),
            usage: None,
        }
    }

    fn usage(input_tokens: u64) -> TokenUsage {
        TokenUsage {
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            cost_usd: None,
            input_tokens,
            output_tokens: 0,
        }
    }

    #[test]
    fn a_settlement_for_an_unknown_owner_is_ignored() {
        let session = claimed_session("task_1");
        let settled = settle_task_agent_invocation(
            "task_2",
            &child_result(
                AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: json!("done"),
                    },
                    usage_delta: usage(0),
                },
                json!("done"),
            ),
            &session,
            None,
        );
        assert!(!settled.settled);
        assert_eq!(settled.session, session);
        assert_eq!(settled.completion, None);
    }

    #[test]
    fn a_terminal_settlement_removes_the_handle_and_emits_completion() {
        let session = claimed_session("task_1");
        let settled = settle_task_agent_invocation(
            "task_1",
            &child_result(
                AgentTurnOutcome::Terminal {
                    result: AgentTurnResult::Succeeded {
                        output: json!("done"),
                    },
                    usage_delta: usage(7),
                },
                json!("done"),
            ),
            &session,
            None,
        );
        assert!(settled.settled);
        assert!(read_agent_handles(settled.session.state.as_ref()).is_empty());
        match settled.completion.expect("completion") {
            StreamEventBody::SubagentCompleted(data) => {
                assert_eq!(data.call_id, "call-1");
                assert_eq!(data.subagent_name, "writer");
                assert_eq!(data.output, "done");
            }
            other => panic!("unexpected event {other:?}"),
        }
        // The child's usage folded into the parent's session totals.
        assert_eq!(
            adam_harness::turn_tag_state::get_session_token_usage(&settled.session).input_tokens,
            7
        );
    }

    #[test]
    fn a_parked_success_leaves_the_handle_available() {
        let settled = settle_task_agent_invocation(
            "task_1",
            &child_result(
                AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Succeeded {
                        output: json!("draft"),
                    },
                    usage_delta: usage(0),
                },
                json!("draft"),
            ),
            &claimed_session("task_1"),
            None,
        );
        let handles = read_agent_handles(settled.session.state.as_ref());
        assert_eq!(handles.len(), 1);
        assert_eq!(handles[0].phase(), "available");
    }

    #[test]
    fn a_parked_cancellation_parks_the_handle_with_its_status() {
        let settled = settle_task_agent_invocation(
            "task_1",
            &child_result(
                AgentTurnOutcome::Parked {
                    result: AgentTurnResult::Cancelled,
                    usage_delta: usage(0),
                },
                json!("cancelled"),
            ),
            &claimed_session("task_1"),
            None,
        );
        let handles = read_agent_handles(settled.session.state.as_ref());
        assert!(matches!(
            &handles[0],
            AgentHandle::Parked { last_status, .. } if last_status == "(cancelled)"
        ));
        assert_eq!(
            settled.completion, None,
            "a cancelled turn emits no completion"
        );
    }

    #[test]
    fn releasing_an_owner_drops_its_leases() {
        let session = claimed_session("task_1");
        let released = release_agent_invocation_owner("task_1", &session, false);
        assert!(
            read_agent_handles(released.state.as_ref())
                .iter()
                .all(|handle| !matches!(handle, AgentHandle::Claimed { .. }))
        );
        let abandoned = release_agent_invocation_owner("task_1", &session, true);
        assert!(
            read_agent_handles(abandoned.state.as_ref())
                .iter()
                .all(|handle| !matches!(handle, AgentHandle::Claimed { .. }))
        );
    }

    #[test]
    fn a_failed_claim_is_projected_onto_its_closed_error_code() {
        let action = adam_protocol::RuntimeAgentDispatchRequest::SubagentCall {
            call_id: "call-1".into(),
            description: String::new(),
            input: Default::default(),
            name: "writer".into(),
            node_id: "node-1".into(),
            subagent_name: "writer".into(),
        };
        let busy = AgentHandleStoreCommandResult::Busy {
            handle: AgentHandle::Claimed {
                identity: identity(),
                operation_id: "op-1".into(),
                call_id: Some("call-1".into()),
                address: address(),
                owner_id: "task_9".into(),
            },
        };
        let result = create_task_claim_error(&action, "ag_writer:abc", &busy);
        assert_eq!(result.output["code"], json!(AGENT_BUSY));
        assert!(
            result.output["message"]
                .as_str()
                .expect("message")
                .contains("task \"task_9\"")
        );

        let mismatch = AgentHandleStoreCommandResult::Mismatch {
            handle: AgentHandle::Available {
                identity: identity(),
                address: address(),
            },
        };
        assert_eq!(
            create_task_claim_error(&action, "ag_writer:abc", &mismatch).output["code"],
            json!(AGENT_MISMATCH)
        );
        assert_eq!(
            create_task_claim_error(
                &action,
                "ag_writer:abc",
                &AgentHandleStoreCommandResult::Unknown
            )
            .output["code"],
            json!(AGENT_UNREACHABLE)
        );
    }
}
