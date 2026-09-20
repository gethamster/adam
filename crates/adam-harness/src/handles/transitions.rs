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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handles::operation_id::derive_agent_operation_id;
    use crate::handles::store::derive_agent_id;
    use crate::types::CompactionConfig;
    use adam_protocol::TokenUsage;
    use serde_json::json;

    const ZERO_USAGE: TokenUsage = TokenUsage {
        cache_read_tokens: 0,
        cache_write_tokens: 0,
        cost_usd: None,
        input_tokens: 0,
        output_tokens: 0,
    };

    fn create_session() -> HarnessSession {
        HarnessSession {
            compaction: CompactionConfig {
                recent_window_size: 4,
                threshold: 1_000_000,
                ..Default::default()
            },
            continuation_token: "continuation_test".into(),
            session_id: "session_parent".into(),
            ..Default::default()
        }
    }

    fn start_operation() -> AgentOperation {
        AgentOperation::Start {
            call_id: "call_1".into(),
            id: derive_agent_operation_id("call_1", "session_parent", "turn_1"),
            parent_turn_id: "turn_1".into(),
        }
    }

    fn identity() -> AgentIdentity {
        AgentIdentity {
            id: derive_agent_id("research", start_operation().id()),
            name: "research".into(),
            node_id: "node_research".into(),
        }
    }

    fn address() -> AgentAddress {
        AgentAddress::Local {
            continuation_token: "continuation_child".into(),
            session_id: "session_child".into(),
        }
    }

    fn start_target() -> AgentStartTarget {
        AgentStartTarget::Local {
            continuation_token: "continuation_child".into(),
        }
    }

    fn prepared_session() -> HarnessSession {
        prepare_agent_start(
            &create_session(),
            identity(),
            start_operation(),
            start_target(),
        )
        .expect("prepares")
    }

    fn running_session() -> HarnessSession {
        confirm_agent_started(&prepared_session(), start_operation().id(), address())
            .expect("confirms")
    }

    fn parked_session() -> HarnessSession {
        let settled = settle_agent_turn(
            &running_session(),
            start_operation().id(),
            &AgentTurnOutcome::Parked {
                result: AgentTurnResult::Succeeded {
                    output: json!("initial findings"),
                },
                usage_delta: ZERO_USAGE,
            },
        )
        .expect("settles");
        match settled {
            SettleAgentTurnResult::Settled(session) => session,
            SettleAgentTurnResult::Ignored => panic!("expected settled"),
        }
    }

    fn handles_of_session(session: &HarnessSession) -> Vec<AgentHandle> {
        get_agent_handle_store(session.state.as_ref())
            .expect("a valid store")
            .map(|store| store.handles)
            .unwrap_or_default()
    }

    fn store_of(handles: Vec<AgentHandle>) -> AgentHandleStore {
        AgentHandleStore {
            handles,
            extra: Default::default(),
        }
    }

    mod prepare_agent_start {
        use super::*;

        #[test]
        fn records_starting_ownership_before_any_side_effect() {
            assert_eq!(
                handles_of_session(&prepared_session()),
                vec![AgentHandle::Starting {
                    identity: identity(),
                    operation: start_operation(),
                    target: start_target(),
                }]
            );
        }

        #[test]
        fn errors_when_the_identity_already_exists() {
            let error = super::super::prepare_agent_start(
                &prepared_session(),
                identity(),
                start_operation(),
                start_target(),
            )
            .expect_err("a rejection");
            assert!(
                error.error_message().contains(&identity().id),
                "{}",
                error.error_message()
            );
        }
    }

    mod confirm_agent_started {
        use super::*;

        #[test]
        fn moves_starting_to_running_with_the_confirmed_address() {
            assert_eq!(
                handles_of_session(&running_session()),
                vec![AgentHandle::Running {
                    address: address(),
                    identity: identity(),
                    operation: start_operation(),
                }]
            );
        }

        #[test]
        fn is_a_replay_no_op_when_the_handle_is_already_running() {
            let running = running_session();
            assert_eq!(
                super::super::confirm_agent_started(&running, start_operation().id(), address())
                    .expect("confirms"),
                running
            );
        }

        #[test]
        fn errors_for_an_operation_that_was_never_prepared() {
            let error =
                super::super::confirm_agent_started(&create_session(), "op_unprepared", address())
                    .expect_err("a rejection");
            assert!(
                error.error_message().contains("op_unprepared"),
                "{}",
                error.error_message()
            );
        }
    }

    mod reject_agent_effect {
        use super::*;

        #[test]
        fn deletes_a_dead_start() {
            let session = super::super::reject_agent_effect(
                &prepared_session(),
                start_operation().id(),
                RejectDisposition::Dead,
            )
            .expect("rejects");
            assert_eq!(handles_of_session(&session), Vec::new());
        }

        #[test]
        fn restores_parked_with_the_previous_status_for_a_retryable_continuation() {
            let continue_operation = AgentOperation::Continue {
                call_id: "call_2".into(),
                id: "op_continue".into(),
                parent_turn_id: "turn_2".into(),
                previous_status: "initial findings".into(),
            };
            let prepared = write_handles(
                &parked_session(),
                vec![AgentHandle::Running {
                    address: address(),
                    identity: identity(),
                    operation: continue_operation,
                }],
            )
            .expect("writes");

            let restored = super::super::reject_agent_effect(
                &prepared,
                "op_continue",
                RejectDisposition::Retryable,
            )
            .expect("rejects");

            assert_eq!(
                handles_of_session(&restored),
                vec![AgentHandle::Parked {
                    address: address(),
                    identity: identity(),
                    last_status: "initial findings".into(),
                }]
            );
        }

        #[test]
        fn deletes_a_running_start_even_when_the_failure_is_retryable() {
            // A fresh start has no parked state to restore; the model retries by starting a new
            // agent instead.
            let session = super::super::reject_agent_effect(
                &running_session(),
                start_operation().id(),
                RejectDisposition::Retryable,
            )
            .expect("rejects");
            assert_eq!(handles_of_session(&session), Vec::new());
        }

        #[test]
        fn ignores_unknown_operations() {
            let parked = parked_session();
            assert_eq!(
                super::super::reject_agent_effect(&parked, "op_gone", RejectDisposition::Dead)
                    .expect("rejects"),
                parked
            );
        }
    }

    mod abandon_running_agent_turns {
        use super::*;

        #[test]
        fn parks_a_running_handle_as_cancelled_so_it_stays_resumable() {
            let abandoned =
                super::super::abandon_running_agent_turns(&running_session()).expect("abandons");
            assert_eq!(
                handles_of_session(&abandoned),
                vec![AgentHandle::Parked {
                    address: address(),
                    identity: identity(),
                    last_status: "(cancelled)".into(),
                }]
            );
        }

        #[test]
        fn returns_the_session_unchanged_when_nothing_is_running() {
            let parked = parked_session();
            assert_eq!(
                super::super::abandon_running_agent_turns(&parked).expect("abandons"),
                parked
            );

            let empty = create_session();
            assert_eq!(
                super::super::abandon_running_agent_turns(&empty).expect("abandons"),
                empty
            );
        }
    }

    mod owner_scoped_handle_claims {
        use super::*;

        #[test]
        fn keeps_a_recorded_workflow_runs_claim_separate_from_a_task_claim() {
            let available = AgentHandle::Available {
                address: address(),
                identity: identity(),
            };
            let (result, store) = apply_agent_handle_store_command(
                &store_of(vec![available]),
                &AgentHandleStoreCommand::Claim {
                    agent_id: identity().id,
                    call_id: Some("call-workflow".into()),
                    expected_target: ExpectedTarget::Local,
                    invoked_name: identity().name,
                    operation_id: "operation-workflow".into(),
                    owner_id: "workflow-run-1".into(),
                },
            );

            let AgentHandleStoreCommandResult::Ready {
                handle: Some(handle),
            } = &result
            else {
                panic!("expected a ready claim, got {result:?}");
            };
            assert_eq!(handle.phase(), "claimed");

            let (competing, _) = apply_agent_handle_store_command(
                &store,
                &AgentHandleStoreCommand::Claim {
                    agent_id: identity().id,
                    call_id: Some("call-task".into()),
                    expected_target: ExpectedTarget::Local,
                    invoked_name: identity().name,
                    operation_id: "operation-task".into(),
                    owner_id: "task_1".into(),
                },
            );
            let AgentHandleStoreCommandResult::Busy {
                handle: AgentHandle::Claimed { owner_id, .. },
            } = &competing
            else {
                panic!("expected a busy claim, got {competing:?}");
            };
            assert_eq!(owner_id, "workflow-run-1");
        }
    }

    mod settle_agent_turn {
        use super::*;

        fn settled(outcome: AgentTurnOutcome) -> SettleAgentTurnResult {
            super::super::settle_agent_turn(&running_session(), start_operation().id(), &outcome)
                .expect("settles")
        }

        #[test]
        fn parks_the_handle_with_a_truncated_status_on_a_parked_outcome() {
            let result = settled(AgentTurnOutcome::Parked {
                result: AgentTurnResult::Succeeded {
                    output: json!(format!("  padded\n{}  ", "x".repeat(200))),
                },
                usage_delta: ZERO_USAGE,
            });
            let SettleAgentTurnResult::Settled(session) = result else {
                panic!("expected settled");
            };
            let handles = handles_of_session(&session);
            let AgentHandle::Parked { last_status, .. } = &handles[0] else {
                panic!("expected a parked handle");
            };
            assert!(last_status.chars().count() <= 120);
            assert!(last_status.starts_with("padded x"), "{last_status}");
        }

        #[test]
        fn deletes_the_handle_on_a_terminal_outcome_including_failures() {
            let result = settled(AgentTurnOutcome::Terminal {
                result: AgentTurnResult::Failed {
                    error: json!({ "code": "BOOM" }),
                },
                usage_delta: ZERO_USAGE,
            });
            let SettleAgentTurnResult::Settled(session) = result else {
                panic!("expected settled");
            };
            assert_eq!(handles_of_session(&session), Vec::new());
        }

        #[test]
        fn keeps_a_failed_but_parked_child_resumable() {
            let result = settled(AgentTurnOutcome::Parked {
                result: AgentTurnResult::Failed {
                    error: json!("model overloaded"),
                },
                usage_delta: ZERO_USAGE,
            });
            let SettleAgentTurnResult::Settled(session) = result else {
                panic!("expected settled");
            };
            assert_eq!(handles_of_session(&session)[0].phase(), "parked");
        }

        #[test]
        fn ignores_stale_operations() {
            assert_eq!(
                super::super::settle_agent_turn(
                    &running_session(),
                    "op_stale",
                    &AgentTurnOutcome::Parked {
                        result: AgentTurnResult::Succeeded { output: json!("") },
                        usage_delta: ZERO_USAGE,
                    },
                )
                .expect("settles"),
                SettleAgentTurnResult::Ignored
            );
        }
    }

    mod agent_handle_store_task_leases {
        use super::*;

        #[test]
        fn reserves_and_confirms_a_task_owned_start_then_releases_it_for_another_task() {
            let (reserved, reserved_store) = apply_agent_handle_store_command(
                &AgentHandleStore::default(),
                &AgentHandleStoreCommand::Reserve {
                    call_id: None,
                    identity: identity(),
                    operation_id: "operation-1".into(),
                    owner_id: "task-1".into(),
                },
            );
            let AgentHandleStoreCommandResult::Ready {
                handle: Some(handle),
            } = &reserved
            else {
                panic!("expected a ready reservation, got {reserved:?}");
            };
            assert_eq!(handle.phase(), "reserved");

            let (confirmed, confirmed_store) = apply_agent_handle_store_command(
                &reserved_store,
                &AgentHandleStoreCommand::Confirm {
                    address: address(),
                    operation_id: "operation-1".into(),
                    owner_id: "task-1".into(),
                },
            );
            assert_eq!(
                confirmed,
                AgentHandleStoreCommandResult::Ready {
                    handle: Some(AgentHandle::Claimed {
                        address: address(),
                        call_id: None,
                        identity: identity(),
                        operation_id: "operation-1".into(),
                        owner_id: "task-1".into(),
                    })
                }
            );

            let (_, released_store) = apply_agent_handle_store_command(
                &confirmed_store,
                &AgentHandleStoreCommand::ReleaseOwner {
                    owner_id: "task-1".into(),
                },
            );
            assert_eq!(
                released_store.handles,
                vec![AgentHandle::Available {
                    address: address(),
                    identity: identity(),
                }]
            );
        }

        #[test]
        fn claims_a_parked_child_through_the_owner_scoped_continuation_path() {
            let parked = AgentHandle::Parked {
                address: address(),
                identity: identity(),
                last_status: "(cancelled)".into(),
            };
            let (claimed, _) = apply_agent_handle_store_command(
                &store_of(vec![parked]),
                &AgentHandleStoreCommand::Claim {
                    agent_id: identity().id,
                    call_id: None,
                    expected_target: ExpectedTarget::Local,
                    invoked_name: identity().name,
                    operation_id: "operation-2".into(),
                    owner_id: "workflow-run-2".into(),
                },
            );

            let AgentHandleStoreCommandResult::Ready {
                handle: Some(AgentHandle::Claimed { owner_id, .. }),
            } = &claimed
            else {
                panic!("expected a ready claim, got {claimed:?}");
            };
            assert_eq!(owner_id, "workflow-run-2");
        }

        #[test]
        fn parks_claimed_workflow_owners_as_cancelled_without_changing_available_handles() {
            let claimed = AgentHandle::Claimed {
                address: address(),
                call_id: None,
                identity: identity(),
                operation_id: "operation-1".into(),
                owner_id: "workflow-run-1".into(),
            };
            let available_identity = AgentIdentity {
                id: "agent-2".into(),
                ..identity()
            };
            let session = write_handles(
                &create_session(),
                vec![
                    claimed,
                    AgentHandle::Available {
                        address: address(),
                        identity: available_identity.clone(),
                    },
                ],
            )
            .expect("writes");

            let owners: HashSet<String> = ["workflow-run-1".to_string()].into_iter().collect();
            assert_eq!(
                handles_of_session(
                    &abandon_agent_invocation_owners(&session, &owners).expect("abandons")
                ),
                vec![
                    AgentHandle::Parked {
                        address: address(),
                        identity: identity(),
                        last_status: "(cancelled)".into(),
                    },
                    AgentHandle::Available {
                        address: address(),
                        identity: available_identity,
                    },
                ]
            );
        }

        #[test]
        fn allows_only_one_task_to_claim_an_available_session_agent() {
            let available = AgentHandle::Available {
                address: address(),
                identity: identity(),
            };
            let (claimed, claimed_store) = apply_agent_handle_store_command(
                &store_of(vec![available]),
                &AgentHandleStoreCommand::Claim {
                    agent_id: identity().id,
                    call_id: None,
                    expected_target: ExpectedTarget::Local,
                    invoked_name: identity().name,
                    operation_id: "operation-2".into(),
                    owner_id: "task-2".into(),
                },
            );
            let AgentHandleStoreCommandResult::Ready {
                handle: Some(handle),
            } = &claimed
            else {
                panic!("expected a ready claim, got {claimed:?}");
            };
            assert_eq!(handle.phase(), "claimed");

            let (competing, competing_store) = apply_agent_handle_store_command(
                &claimed_store,
                &AgentHandleStoreCommand::Claim {
                    agent_id: identity().id,
                    call_id: None,
                    expected_target: ExpectedTarget::Local,
                    invoked_name: identity().name,
                    operation_id: "operation-3".into(),
                    owner_id: "task-3".into(),
                },
            );
            let AgentHandleStoreCommandResult::Busy {
                handle: AgentHandle::Claimed { owner_id, .. },
            } = &competing
            else {
                panic!("expected a busy claim, got {competing:?}");
            };
            assert_eq!(owner_id, "task-2");
            assert_eq!(competing_store, claimed_store);
        }

        #[test]
        fn rejects_a_name_or_target_mismatch_without_changing_the_store() {
            let available = AgentHandle::Available {
                address: address(),
                identity: identity(),
            };
            for (expected_target, invoked_name) in [
                (ExpectedTarget::Local, "writer".to_string()),
                (ExpectedTarget::Remote, identity().name),
            ] {
                let (result, store) = apply_agent_handle_store_command(
                    &store_of(vec![available.clone()]),
                    &AgentHandleStoreCommand::Claim {
                        agent_id: identity().id,
                        call_id: None,
                        expected_target,
                        invoked_name,
                        operation_id: "operation-2".into(),
                        owner_id: "task-2".into(),
                    },
                );
                assert!(
                    matches!(result, AgentHandleStoreCommandResult::Mismatch { .. }),
                    "{result:?}"
                );
                assert_eq!(store.handles, vec![available.clone()]);
            }
        }

        #[test]
        fn does_not_let_one_task_remove_another_tasks_claimed_agent() {
            let claimed = AgentHandle::Claimed {
                address: address(),
                call_id: None,
                identity: identity(),
                operation_id: "operation-1".into(),
                owner_id: "task-1".into(),
            };
            let (result, store) = apply_agent_handle_store_command(
                &store_of(vec![claimed.clone()]),
                &AgentHandleStoreCommand::Remove {
                    agent_id: identity().id,
                    owner_id: "task-2".into(),
                },
            );

            assert_eq!(
                result,
                AgentHandleStoreCommandResult::Busy {
                    handle: claimed.clone()
                }
            );
            assert_eq!(store.handles, vec![claimed]);
        }
    }
}
