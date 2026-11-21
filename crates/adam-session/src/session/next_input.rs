//! Waiting for the next input a parked owner must act on
//! (`execution/session/next-input.ts`).
//!
//! While an authorization challenge is open, its callbacks collect in the queue and resume the
//! challenge once every expected attempt has reported; ordinary deliveries keep starting turns in
//! the meantime. Fully routed descendant deliveries leave nothing for the parent, so the wait
//! continues.

use std::collections::BTreeSet;

use adam_protocol::DeliverPayload;
use adam_tasks::cohorts::{get_session_resolved_task_ids, get_session_task_cohort_map};

use crate::child_session_runtime::{ChildSessionRuntime, RoutedDelivery};
use crate::error::SessionResult;
use crate::session::admission::{
    AdmissionInput, SessionAdmission, admit_received_session_inbox_payload,
    apply_session_cancellation,
};
use crate::session::input_queue::{
    SessionControl, SessionInputQueue, SessionInputSelection, TakeNextOptions, TaskCohorts,
    TurnSelection,
};
use crate::session::route_selected_delivery::{RoutedTurnSelection, route_selected_delivery};
use crate::session::state_cursor::SessionStateCursor;
use crate::session_inbox::SessionInbox;
use crate::tools::workflow::messages::WorkflowToolRunMessage;

/// What the parked owner must do next.
#[derive(Clone, Debug, PartialEq)]
pub enum NextTurnInstruction {
    Workflow(WorkflowToolRunMessage),
    AuthorizationResume { payloads: Vec<DeliverPayload> },
    Control(SessionControl),
    Closed,
    CancelTurn { held_signin_turn_id: Option<String> },
    Turn(TurnSelection),
}

/// Options for [`next_turn_delivery`].
#[derive(Clone, Debug, Default)]
pub struct NextTurnOptions {
    pub defer_deliveries: bool,
    pub expected_attempt_ids: BTreeSet<String>,
}

/// Waits for the next actionable input.
pub async fn next_turn_delivery(
    ctx: &adam_workflow::WorkflowCtx,
    inbox: &SessionInbox,
    cursor: &mut SessionStateCursor,
    queue: &mut SessionInputQueue,
    children: &dyn ChildSessionRuntime,
    owner_run_id: &str,
    options: &NextTurnOptions,
) -> SessionResult<NextTurnInstruction> {
    // A delivery admitted while the owner was fully idle is the only kind that may move the
    // session to another deployment.
    let mut fresh_sequence: Option<u64> = None;
    loop {
        for admission in queue.task_deliveries() {
            // eve's `routeDeliverToChildren` applies the task envelope in the same pass.
            let delivery = crate::session_workflow_tool_run::route_task_envelope(
                cursor,
                children,
                admission.delivery.clone(),
            )
            .await?;
            if delivery.payloads.is_empty() {
                queue.replace_delivery(admission.sequence, None);
                continue;
            }
            let publication = cursor.event_publication();
            let routed = children
                .route_deliver_to_children(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    delivery,
                    &queue.native_receipts_for_admission(admission.sequence),
                    publication.clone(),
                )
                .await?;
            cursor.apply(routed.transition()).await?;
            if let Some(source) = publication.completed_relay_source() {
                cursor.publish_completed_relay_answers(source).await?;
            }
            match routed {
                RoutedDelivery::CancelTurn { .. } => {
                    queue.replace_delivery(admission.sequence, None);
                    return Ok(NextTurnInstruction::CancelTurn {
                        held_signin_turn_id: None,
                    });
                }
                RoutedDelivery::Remainder { remainder, .. } => {
                    queue.replace_delivery_with_indices(
                        admission.sequence,
                        remainder,
                        publication.remainder_indices().as_deref(),
                    )?;
                }
            }
        }
        let mut cohorts: TaskCohorts =
            get_session_task_cohort_map(cursor.session_state().session_state())
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?
                .into_iter()
                .collect();
        let resolved_task_ids =
            get_session_resolved_task_ids(cursor.session_state().session_state())
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
        queue.bind_current_hold(&adam_harness::types::HarnessSession {
            session_id: cursor.session_state().session_id.clone(),
            state: cursor.session_state().session().state.clone(),
            ..Default::default()
        });
        let held = super::held_caller::HeldCaller::read(cursor.session_state().session_state())?;
        if let Some(held) = &held {
            let owned = held.owned_task_ids(cursor.session_state().session_state())?;
            cohorts.retain(|task_id, _| owned.contains(task_id));
        }
        let owned_deliveries = held
            .as_ref()
            .map(|held| held.owned_deliveries(cursor.session_state().session_state()))
            .transpose()?
            .unwrap_or_default();
        let selected = queue.take_next_for_held_caller(
            &cohorts,
            &TakeNextOptions {
                defer_deliveries: options.defer_deliveries,
                held_principal: {
                    let durable =
                        crate::durable_session_store::read_durable_session(cursor.session_state())?;
                    let session = adam_harness::types::HarnessSession {
                        state: durable.state,
                        ..Default::default()
                    };
                    if !cursor.session_state().emission_state.turn_id.is_empty()
                        || cursor.session_state().has_proxy_input_requests
                        || super::turn_principal::holds_turn_principal(&session)
                    {
                        Some(
                            cursor
                                .serialized_context()
                                .get(adam_context::keys::AUTH_KEY.name())
                                .cloned()
                                .map(
                                    serde_json::from_value::<
                                        Option<adam_protocol::SessionAuthContext>,
                                    >,
                                )
                                .transpose()?
                                .flatten(),
                        )
                    } else {
                        None
                    }
                },
                resolved_task_ids,
                // The policy the turn step resolved and persisted (`TaskDeliveryPolicyKey`).
                task_delivery_policy: Some(
                    if cursor
                        .serialized_context()
                        .get(adam_context::key_names::TASK_DELIVERY_POLICY_CONTEXT_KEY_NAME)
                        .and_then(adam_protocol::JsonValue::as_str)
                        == Some("auto")
                    {
                        adam_protocol::TaskDeliveryPolicy::Auto
                    } else {
                        adam_protocol::TaskDeliveryPolicy::Cohort
                    },
                ),
                expected_attempt_ids: options.expected_attempt_ids.clone(),
                fresh_sequence: if inbox.has_pending()? {
                    None
                } else {
                    fresh_sequence
                },
            },
            held.as_ref(),
            &owned_deliveries,
        )?;
        match selected {
            Some(SessionInputSelection::Control(control)) => {
                return Ok(NextTurnInstruction::Control(control));
            }
            Some(SessionInputSelection::AuthorizationResume { payloads }) => {
                return Ok(NextTurnInstruction::AuthorizationResume { payloads });
            }
            Some(SessionInputSelection::Turn(selection)) => {
                match route_selected_delivery(selection, cursor, children).await? {
                    RoutedTurnSelection::CancelTurn => {
                        return Ok(NextTurnInstruction::CancelTurn {
                            held_signin_turn_id: None,
                        });
                    }
                    RoutedTurnSelection::Consumed => continue,
                    RoutedTurnSelection::Turn(selection) => {
                        return Ok(NextTurnInstruction::Turn(selection));
                    }
                }
            }
            None => {}
        }

        // A delivery may already be pumped by the time the owner exits its committed waiting
        // step. It is still an idle arrival when no earlier input was admitted; the `has_pending`
        // check above rejects a burst with later buffered input.
        let was_idle = queue.pending_count() == 0;
        let Some(payload) = inbox.next_received().await? else {
            return Ok(NextTurnInstruction::Closed);
        };
        let mut input = AdmissionInput {
            ctx,
            cursor,
            queue,
            children,
            owner_run_id,
        };
        let admitted = admit_received_session_inbox_payload(&payload, &mut input).await?;
        fresh_sequence = match (&admitted, was_idle) {
            (SessionAdmission::Delivery(admission), true) => Some(admission.sequence),
            _ => None,
        };
        match admitted {
            SessionAdmission::Workflow(message) => {
                return Ok(NextTurnInstruction::Workflow(message));
            }
            SessionAdmission::Cancel(command) => {
                let durable = crate::durable_session_store::read_durable_session(
                    input.cursor.session_state(),
                )?;
                let session = adam_harness::types::HarnessSession {
                    session_id: input.cursor.session_state().session_id.clone(),
                    state: durable.state,
                    ..Default::default()
                };
                let cancels_budget =
                    held_budget_cancellation(&session, &command, input.owner_run_id)?;
                let held_signin_turn_id = adam_harness::clear_context::held_signin_cancel_turn(
                    &session,
                    command.turn_id.as_deref(),
                )?;
                let cancels_held_caller = command.task_id.is_none()
                    && super::held_caller::HeldCaller::read(
                        input.cursor.session_state().session_state(),
                    )?
                    .is_some_and(|held| {
                        command
                            .turn_id
                            .as_ref()
                            .is_none_or(|turn_id| held.contributing_turn_ids.contains(turn_id))
                    });
                let workflow_turn =
                    adam_tasks::workflow_tool_runs::get_unique_blocking_workflow_turn(
                        session.state.as_ref(),
                    )
                    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
                let cancels_workflow = command.task_id.is_none()
                    && workflow_turn.as_ref().is_some_and(|turn| {
                        command
                            .turn_id
                            .as_ref()
                            .is_none_or(|requested| requested == turn)
                            && adam_harness::coordination::get_pending_coordination_batch(
                                session.state.as_ref(),
                            )
                            .is_none_or(|batch| batch.event.turn_id == *turn)
                    });
                apply_session_cancellation(&command, &mut input).await?;
                if let Some(receipt) = payload.receipt() {
                    super::delivery_publication::settle_cancel_command(
                        input.ctx,
                        super::delivery_publication::enabled(input.cursor.serialized_context()),
                        &receipt.receipt_id,
                        command.turn_id.is_none()
                            || command.tasks == Some(true)
                            || command.task_id.is_some()
                            || cancels_budget
                            || held_signin_turn_id.is_some()
                            || cancels_held_caller
                            || cancels_workflow,
                    )
                    .await?;
                }
                if cancels_budget
                    || held_signin_turn_id.is_some()
                    || cancels_held_caller
                    || cancels_workflow
                {
                    return Ok(NextTurnInstruction::CancelTurn {
                        held_signin_turn_id,
                    });
                }
            }
            SessionAdmission::Delivery(_)
            | SessionAdmission::Consumed
            | SessionAdmission::RuntimeActionResult(_) => {}
        }
    }
}

/// A budget wait belongs to its exact unfinished turn, not an arbitrary pending public ID.
/// Controls addressing a task or another turn must not consume this hold.
fn held_budget_cancellation(
    session: &adam_harness::types::HarnessSession,
    command: &adam_protocol::CancelCommand,
    native_run_id: &str,
) -> SessionResult<bool> {
    if command.task_id.is_some() {
        return Ok(false);
    }
    let Some(held) = adam_harness::prompt_selection::current_session_limit_hold(session)? else {
        return Ok(false);
    };
    if !selects_budget_turn(command, &held.turn_id) {
        return Ok(false);
    }
    if !super::held_request_admission::request_owners_verified(session, &held.owners, native_run_id)
    {
        return Err(crate::error::SessionError::message(
            "The held session-limit publication owner is unavailable.",
        ));
    }
    Ok(true)
}

fn selects_budget_turn(command: &adam_protocol::CancelCommand, turn_id: &str) -> bool {
    command.task_id.is_none()
        && !turn_id.is_empty()
        && command
            .turn_id
            .as_deref()
            .is_none_or(|selected| selected == turn_id)
}

#[cfg(test)]
mod budget_cancel_tests {
    use super::selects_budget_turn;
    use adam_protocol::CancelCommand;

    #[test]
    fn budget_cancellation_keeps_exact_turn_and_task_control_boundaries() {
        assert!(selects_budget_turn(
            &CancelCommand::default(),
            "held-budget"
        ));
        let selected = CancelCommand {
            turn_id: Some("held-budget".into()),
            ..Default::default()
        };
        assert!(selects_budget_turn(&selected, "held-budget"));
        assert!(!selects_budget_turn(&selected, "other-turn"));
        assert!(!selects_budget_turn(&CancelCommand::default(), ""));
        let task = CancelCommand {
            task_id: Some("task-only".into()),
            ..selected
        };
        assert!(!selects_budget_turn(&task, "held-budget"));
    }
}
