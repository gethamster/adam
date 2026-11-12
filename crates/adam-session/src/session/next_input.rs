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
    AdmissionInput, SessionAdmission, admit_session_inbox_payload, apply_session_cancellation,
};
use crate::session::input_queue::{
    SessionControl, SessionInputQueue, SessionInputSelection, TakeNextOptions, TurnSelection,
};
use crate::session::route_selected_delivery::{RoutedTurnSelection, route_selected_delivery};
use crate::session::state_cursor::SessionStateCursor;
use crate::session_inbox::SessionInbox;
use crate::tools::workflow::messages::WorkflowToolRunMessage;

/// What the parked owner must do next.
#[derive(Clone, Debug, PartialEq)]
pub enum NextTurnInstruction {
    ResumeAllowance,
    Workflow(WorkflowToolRunMessage),
    AuthorizationResume { payloads: Vec<DeliverPayload> },
    Control(SessionControl),
    Closed,
    CancelTurn,
    Turn(TurnSelection),
}

/// Options for [`next_turn_delivery`].
#[derive(Clone, Debug, Default)]
pub struct NextTurnOptions {
    pub defer_deliveries: bool,
    pub expected_attempt_ids: BTreeSet<String>,
}

/// Waits for the next actionable input.
/// Whether this parent waits only on reserved child allowance that is now free again, or has
/// reached an actual usage limit that its resumed turn must report.
fn allowance_wait_released(cursor: &SessionStateCursor) -> crate::error::SessionResult<bool> {
    let durable = cursor.session_state().session();
    if durable
        .state
        .as_ref()
        .and_then(|state| state.get(adam_harness::local_allowance::RESERVATION_WAIT_KEY))
        .and_then(|value| value.as_bool())
        != Some(true)
    {
        return Ok(false);
    }
    let session = adam_harness::types::HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        limits: durable.limits,
        ..Default::default()
    };
    Ok(
        !adam_harness::local_allowance::unreserved_quota(&session)?.exhausted()
            || adam_harness::turn_tag_state::get_session_usage_limit_violation(&session).is_some(),
    )
}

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
            let routed = children
                .route_deliver_to_children(
                    cursor.serialized_context(),
                    cursor.session_state(),
                    delivery,
                )
                .await?;
            cursor.apply(routed.transition()).await?;
            match routed {
                RoutedDelivery::CancelTurn { .. } => {
                    queue.replace_delivery(admission.sequence, None);
                    return Ok(NextTurnInstruction::CancelTurn);
                }
                RoutedDelivery::Remainder { remainder, .. } => {
                    queue.replace_delivery(admission.sequence, remainder);
                }
            }
        }
        // A routed task receipt or workflow message can release the reservation this parked
        // parent waits on; it then resumes the same turn.
        if allowance_wait_released(cursor)? {
            return Ok(NextTurnInstruction::ResumeAllowance);
        }
        let cohorts = get_session_task_cohort_map(cursor.session_state().session_state())
            .map_err(|error| crate::error::SessionError::message(error.to_string()))?
            .into_iter()
            .collect();
        let resolved_task_ids =
            get_session_resolved_task_ids(cursor.session_state().session_state())
                .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
        let selected = queue.take_next(
            &cohorts,
            &TakeNextOptions {
                defer_deliveries: options.defer_deliveries,
                defer_turns_for_allowance: {
                    let child = adam_harness::local_allowance::read_child_allowance(
                        cursor.session_state().session_state(),
                    )
                    .map_err(|error| crate::error::SessionError::message(error.to_string()))?;
                    child.is_some_and(|child| {
                        child.phase
                            == adam_harness::local_allowance::ChildAllowancePhase::AwaitingGrant
                    }) || cursor
                        .session_state()
                        .session_state()
                        .and_then(|state| {
                            state.get(adam_harness::local_allowance::RESERVATION_WAIT_KEY)
                        })
                        .and_then(|value| value.as_bool())
                        == Some(true)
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
                        return Ok(NextTurnInstruction::CancelTurn);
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
        let Some(payload) = inbox.next().await? else {
            return Ok(NextTurnInstruction::Closed);
        };
        let mut input = AdmissionInput {
            ctx,
            cursor,
            queue,
            children,
            owner_run_id,
        };
        let admitted = admit_session_inbox_payload(&payload, &mut input).await?;
        fresh_sequence = match (&admitted, was_idle) {
            (SessionAdmission::Delivery(admission), true) => Some(admission.sequence),
            _ => None,
        };
        match admitted {
            SessionAdmission::Workflow(message) => {
                return Ok(NextTurnInstruction::Workflow(message));
            }
            SessionAdmission::Cancel(command) => {
                apply_session_cancellation(&command, &mut input).await?;
            }
            SessionAdmission::Delivery(_)
            | SessionAdmission::Consumed
            | SessionAdmission::RuntimeActionResult(_) => {}
        }
    }
}
