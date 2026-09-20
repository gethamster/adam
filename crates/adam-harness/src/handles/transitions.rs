//! `subagents/handles/transitions.ts`.

use std::collections::HashSet;

use adam_protocol::{AgentTurnOutcome, AgentTurnResult, JsonValue};

use crate::error::{HarnessError, HarnessResult};
use crate::handles::store::{
    AgentAddress, AgentHandle, AgentHandleStore, AgentHandleStoreCommand,
    AgentHandleStoreCommandResult, AgentIdentity, AgentOperation, AgentStartTarget, ExpectedTarget,
    format_agent_status, get_agent_handle_store, write_handles,
};
use crate::types::HarnessSession;

fn handles_of(session: &HarnessSession) -> HarnessResult<Vec<AgentHandle>> {
    Ok(get_agent_handle_store(session.state.as_ref())?
        .map(|store| store.handles)
        .unwrap_or_default())
}

/// Records intent to start a fresh child; throws when the identity already exists.
pub fn prepare_agent_start(
    session: &HarnessSession,
    identity: AgentIdentity,
    operation: AgentOperation,
    target: AgentStartTarget,
) -> HarnessResult<HarnessSession> {
    let mut handles = handles_of(session)?;
    if handles
        .iter()
        .any(|handle| handle.identity().id == identity.id)
    {
        return Err(HarnessError::message(format!(
            "Agent handle \"{}\" already exists.",
            identity.id
        )));
    }
    handles.push(AgentHandle::Starting {
        identity,
        operation,
        target,
    });
    write_handles(session, handles)
}

fn find_active_index(handles: &[AgentHandle], operation_id: &str) -> Option<usize> {
    handles.iter().position(|handle| match handle {
        AgentHandle::Starting { operation, .. } | AgentHandle::Running { operation, .. } => {
            operation.id() == operation_id
        }
        _ => false,
    })
}

/// Confirms a started child: `starting` becomes `running` with the confirmed address.
pub fn confirm_agent_started(
    session: &HarnessSession,
    operation_id: &str,
    address: AgentAddress,
) -> HarnessResult<HarnessSession> {
    let mut handles = handles_of(session)?;
    let Some(index) = find_active_index(&handles, operation_id) else {
        return Err(HarnessError::message(format!(
            "No prepared agent handle for operation \"{operation_id}\"."
        )));
    };
    match handles[index].clone() {
        AgentHandle::Running { .. } => Ok(session.clone()),
        AgentHandle::Starting {
            identity,
            operation,
            ..
        } => {
            handles[index] = AgentHandle::Running {
                address,
                identity,
                operation,
            };
            write_handles(session, handles)
        }
        _ => unreachable!("active handles are starting or running"),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectDisposition {
    Dead,
    Retryable,
}

/// Resolves a dispatch that definitively failed: dead deletes the handle, retryable restores a
/// parked continuation target.
pub fn reject_agent_effect(
    session: &HarnessSession,
    operation_id: &str,
    disposition: RejectDisposition,
) -> HarnessResult<HarnessSession> {
    let mut handles = handles_of(session)?;
    let Some(index) = find_active_index(&handles, operation_id) else {
        return Ok(session.clone());
    };
    if disposition == RejectDisposition::Retryable
        && let AgentHandle::Running {
            identity,
            operation: AgentOperation::Continue {
                previous_status, ..
            },
            address,
        } = handles[index].clone()
    {
        handles[index] = AgentHandle::Parked {
            address,
            identity,
            last_status: previous_status,
        };
        return write_handles(session, handles);
    }
    handles.remove(index);
    write_handles(session, handles)
}

/// Parks every running child when the parent abandons a cancelled turn.
pub fn abandon_running_agent_turns(session: &HarnessSession) -> HarnessResult<HarnessSession> {
    let handles = handles_of(session)?;
    if !handles
        .iter()
        .any(|handle| matches!(handle, AgentHandle::Running { .. }))
    {
        return Ok(session.clone());
    }
    let parked = handles
        .into_iter()
        .map(|handle| match handle {
            AgentHandle::Running {
                identity, address, ..
            } => AgentHandle::Parked {
                address,
                identity,
                last_status: "(cancelled)".into(),
            },
            other => other,
        })
        .collect();
    write_handles(session, parked)
}

/// Result of applying a settled child turn to the store.
#[derive(Clone, Debug, PartialEq)]
pub enum SettleAgentTurnResult {
    Settled(HarnessSession),
    Ignored,
}

/// Applies one settled child turn: `running` becomes `parked` for a parked outcome or is deleted
/// for a terminal outcome. The settlement must carry the operation currently recorded.
pub fn settle_agent_turn(
    session: &HarnessSession,
    operation_id: &str,
    outcome: &AgentTurnOutcome,
) -> HarnessResult<SettleAgentTurnResult> {
    let mut handles = handles_of(session)?;
    let Some(index) = handles.iter().position(|handle| {
        matches!(handle, AgentHandle::Running { operation, .. } if operation.id() == operation_id)
    }) else {
        return Ok(SettleAgentTurnResult::Ignored);
    };
    if outcome.is_terminal() {
        handles.remove(index);
        return Ok(SettleAgentTurnResult::Settled(write_handles(
            session, handles,
        )?));
    }
    let last_status = match outcome.result() {
        AgentTurnResult::Succeeded { output } => format_agent_status(output),
        AgentTurnResult::Failed { error } => format_agent_status(error),
        AgentTurnResult::Cancelled => "(cancelled)".into(),
    };
    if let AgentHandle::Running {
        identity, address, ..
    } = handles[index].clone()
    {
        handles[index] = AgentHandle::Parked {
            address,
            identity,
            last_status,
        };
    }
    Ok(SettleAgentTurnResult::Settled(write_handles(
        session, handles,
    )?))
}

/// Applies one atomic owner lease command to the shared agent handle store.
pub fn apply_agent_handle_store_command(
    store: &AgentHandleStore,
    command: &AgentHandleStoreCommand,
) -> (AgentHandleStoreCommandResult, AgentHandleStore) {
    let replace = |existing_index: usize, handle: AgentHandle| {
        let mut handles = store.handles.clone();
        handles[existing_index] = handle.clone();
        (
            AgentHandleStoreCommandResult::Ready {
                handle: Some(handle),
            },
            AgentHandleStore {
                handles,
                extra: store.extra.clone(),
            },
        )
    };
    match command {
        AgentHandleStoreCommand::Read => (
            AgentHandleStoreCommandResult::Ready { handle: None },
            store.clone(),
        ),
        AgentHandleStoreCommand::Reserve {
            identity,
            operation_id,
            call_id,
            owner_id,
        } => {
            if let Some(existing) = store
                .handles
                .iter()
                .find(|h| h.identity().id == identity.id)
            {
                let ready = match existing {
                    AgentHandle::Reserved {
                        operation_id: existing_operation,
                        owner_id: existing_owner,
                        ..
                    }
                    | AgentHandle::Claimed {
                        operation_id: existing_operation,
                        owner_id: existing_owner,
                        ..
                    } => existing_operation == operation_id && existing_owner == owner_id,
                    _ => false,
                };
                return if ready {
                    (
                        AgentHandleStoreCommandResult::Ready {
                            handle: Some(existing.clone()),
                        },
                        store.clone(),
                    )
                } else {
                    (
                        AgentHandleStoreCommandResult::Busy {
                            handle: existing.clone(),
                        },
                        store.clone(),
                    )
                };
            }
            let handle = AgentHandle::Reserved {
                call_id: call_id.clone(),
                identity: identity.clone(),
                operation_id: operation_id.clone(),
                owner_id: owner_id.clone(),
            };
            let mut handles = store.handles.clone();
            handles.push(handle.clone());
            (
                AgentHandleStoreCommandResult::Ready {
                    handle: Some(handle),
                },
                AgentHandleStore {
                    handles,
                    extra: store.extra.clone(),
                },
            )
        }
        AgentHandleStoreCommand::Confirm {
            address,
            operation_id,
            owner_id,
        } => {
            let Some(index) = store.handles.iter().position(|h| match h {
                AgentHandle::Claimed {
                    operation_id: op,
                    owner_id: owner,
                    ..
                }
                | AgentHandle::Reserved {
                    operation_id: op,
                    owner_id: owner,
                    ..
                } => op == operation_id && owner == owner_id,
                _ => false,
            }) else {
                return (AgentHandleStoreCommandResult::Unknown, store.clone());
            };
            match store.handles[index].clone() {
                existing @ AgentHandle::Claimed { .. } => (
                    AgentHandleStoreCommandResult::Ready {
                        handle: Some(existing),
                    },
                    store.clone(),
                ),
                AgentHandle::Reserved {
                    identity,
                    operation_id,
                    call_id,
                    owner_id,
                } => replace(
                    index,
                    AgentHandle::Claimed {
                        address: address.clone(),
                        call_id,
                        identity,
                        operation_id,
                        owner_id,
                    },
                ),
                _ => unreachable!(),
            }
        }
        AgentHandleStoreCommand::Claim {
            agent_id,
            expected_target,
            call_id,
            invoked_name,
            operation_id,
            owner_id,
        } => {
            let Some(index) = store
                .handles
                .iter()
                .position(|h| &h.identity().id == agent_id)
            else {
                return (AgentHandleStoreCommandResult::Unknown, store.clone());
            };
            let existing = store.handles[index].clone();
            let target_mismatch = match existing.address() {
                Some(address) => {
                    address.is_remote() != (*expected_target == ExpectedTarget::Remote)
                }
                None => false,
            };
            if matches!(
                existing,
                AgentHandle::Starting { .. } | AgentHandle::Running { .. }
            ) || existing.identity().name != *invoked_name
                || (!matches!(existing, AgentHandle::Reserved { .. }) && target_mismatch)
            {
                return (
                    AgentHandleStoreCommandResult::Mismatch { handle: existing },
                    store.clone(),
                );
            }
            match existing {
                AgentHandle::Claimed {
                    operation_id: ref op,
                    owner_id: ref owner,
                    ..
                } => {
                    if op == operation_id && owner == owner_id {
                        (
                            AgentHandleStoreCommandResult::Ready {
                                handle: Some(existing),
                            },
                            store.clone(),
                        )
                    } else {
                        (
                            AgentHandleStoreCommandResult::Busy { handle: existing },
                            store.clone(),
                        )
                    }
                }
                AgentHandle::Reserved { .. } => (
                    AgentHandleStoreCommandResult::Busy { handle: existing },
                    store.clone(),
                ),
                AgentHandle::Available { identity, address }
                | AgentHandle::Parked {
                    identity, address, ..
                } => replace(
                    index,
                    AgentHandle::Claimed {
                        address,
                        call_id: call_id.clone(),
                        identity,
                        operation_id: operation_id.clone(),
                        owner_id: owner_id.clone(),
                    },
                ),
                _ => unreachable!(),
            }
        }
        AgentHandleStoreCommand::Remove { agent_id, owner_id } => {
            let Some(index) = store
                .handles
                .iter()
                .position(|h| &h.identity().id == agent_id)
            else {
                return (
                    AgentHandleStoreCommandResult::Ready { handle: None },
                    store.clone(),
                );
            };
            if let AgentHandle::Claimed {
                owner_id: owner, ..
            } = &store.handles[index]
                && owner != owner_id
            {
                return (
                    AgentHandleStoreCommandResult::Busy {
                        handle: store.handles[index].clone(),
                    },
                    store.clone(),
                );
            }
            let mut handles = store.handles.clone();
            handles.remove(index);
            (
                AgentHandleStoreCommandResult::Ready { handle: None },
                AgentHandleStore {
                    handles,
                    extra: store.extra.clone(),
                },
            )
        }
        AgentHandleStoreCommand::ReleaseOwner { owner_id } => {
            let handles: Vec<AgentHandle> = store
                .handles
                .iter()
                .filter_map(|handle| match handle {
                    AgentHandle::Reserved {
                        owner_id: owner, ..
                    } if owner == owner_id => None,
                    AgentHandle::Claimed {
                        owner_id: owner,
                        address,
                        identity,
                        ..
                    } if owner == owner_id => Some(AgentHandle::Available {
                        address: address.clone(),
                        identity: identity.clone(),
                    }),
                    other => Some(other.clone()),
                })
                .collect();
            let next = if handles == store.handles {
                store.clone()
            } else {
                AgentHandleStore {
                    handles,
                    extra: store.extra.clone(),
                }
            };
            (AgentHandleStoreCommandResult::Ready { handle: None }, next)
        }
    }
}

/// Parks child turns still owned by workflow runs when their parent turn is cancelled.
pub fn abandon_agent_invocation_owners(
    session: &HarnessSession,
    owner_ids: &HashSet<String>,
) -> HarnessResult<HarnessSession> {
    let handles = handles_of(session)?;
    let abandoned: Vec<AgentHandle> = handles
        .iter()
        .filter_map(|handle| match handle {
            AgentHandle::Reserved { owner_id, .. } if owner_ids.contains(owner_id) => None,
            AgentHandle::Claimed {
                owner_id,
                address,
                identity,
                ..
            } if owner_ids.contains(owner_id) => Some(AgentHandle::Parked {
                address: address.clone(),
                identity: identity.clone(),
                last_status: "(cancelled)".into(),
            }),
            other => Some(other.clone()),
        })
        .collect();
    if abandoned == handles {
        return Ok(session.clone());
    }
    write_handles(session, abandoned)
}

/// Applies one owner-scoped handle transition to a harness session.
pub fn apply_task_agent_handle_command(
    session: &HarnessSession,
    command: &AgentHandleStoreCommand,
) -> HarnessResult<(AgentHandleStoreCommandResult, HarnessSession)> {
    let store = get_agent_handle_store(session.state.as_ref())?.unwrap_or_default();
    let (result, applied) = apply_agent_handle_store_command(&store, command);
    let session = if applied == store {
        session.clone()
    } else {
        write_handles(session, applied.handles)?
    };
    Ok((result, session))
}

/// `formatAgentStatus` over a JSON value already produced by the caller.
pub fn status_for_output(output: &JsonValue) -> String {
    format_agent_status(output)
}
