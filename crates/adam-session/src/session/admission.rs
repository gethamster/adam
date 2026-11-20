//! Decoding and admitting one inbox payload (`execution/session/admission.ts`).
//!
//! This boundary never decides whether a delivery steers, starts a turn, or routes to a child;
//! those are selection and delivery-routing policies owned by their respective layers.

use adam_context::ContextContainer;
use adam_protocol::{
    CancelCommand, DecodedSessionInbox, RuntimeActionResultHookPayload,
    SubagentAuthorizationEventHookPayload, SubagentInputRequestHookPayload,
    decode_session_inbox_payload,
};

use crate::child_session_runtime::ChildSessionRuntime;
use crate::error::SessionResult;
use crate::report_dropped_wire_payload_step::report_dropped_wire_payload;
use crate::session::input_queue::{DeliveryAdmission, SessionControl, SessionInputQueue};
use crate::session::state_cursor::SessionStateCursor;
use crate::session_inbox::inbox::{SessionInboxPayload, is_workflow_message, payload_kind};
use crate::tools::workflow::messages::WorkflowToolRunMessage;

/// One canonical admission result, after wire decoding but before turn policy.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionAdmission {
    Delivery(DeliveryAdmission),
    Cancel(CancelCommand),
    Consumed,
    RuntimeActionResult(RuntimeActionResultHookPayload),
    Workflow(WorkflowToolRunMessage),
}

/// Everything the admission boundary may touch.
pub struct AdmissionInput<'a> {
    /// The owning session run: indexed task cancellation sends task commands and journals its
    /// notifications through it.
    pub ctx: &'a adam_workflow::WorkflowCtx,
    pub cursor: &'a mut SessionStateCursor,
    pub queue: &'a mut SessionInputQueue,
    pub children: &'a dyn ChildSessionRuntime,
    pub owner_run_id: &'a str,
}

/// Native inbox admission retains only the receipt proven by that reader. The public JSON
/// admission path deliberately supplies no evidence, even if the payload contains receipt keys.
pub(crate) async fn admit_received_session_inbox_payload(
    received: &crate::session_inbox::ReceivedSessionInboxPayload,
    input: &mut AdmissionInput<'_>,
) -> SessionResult<SessionAdmission> {
    let admitted = admit_session_inbox_payload(received.payload(), input).await?;
    if let SessionAdmission::Delivery(admission) = &admitted
        && let Some(position) = received.position()
    {
        input
            .queue
            .bind_native_position(admission.sequence, position.clone());
    }
    if let SessionAdmission::Delivery(admission) = &admitted
        && let Some(receipt) = received.receipt()
        && receipt.belongs_to(&input.cursor.session_state().session_id)
    {
        input.queue.bind_native_receipt(
            admission.sequence,
            receipt.clone(),
            input
                .cursor
                .serialized_context()
                .get(adam_context::keys::AUTH_KEY.name()),
        );
    }
    Ok(admitted)
}

/// Decodes and admits one inbox payload.
pub async fn admit_session_inbox_payload(
    value: &SessionInboxPayload,
    input: &mut AdmissionInput<'_>,
) -> SessionResult<SessionAdmission> {
    // Check before any child/workflow dispatch, not after an old top-up could grant funding.
    crate::durable_session_store::validate_legacy_usage_obligations(
        &crate::durable_session_store::read_durable_session(input.cursor.session_state())?,
    )?;
    input
        .queue
        .discard_cleared_task_notifications(input.cursor.session_state().session_state())?;
    match payload_kind(value) {
        "runtime-action-result" => {
            let payload: RuntimeActionResultHookPayload = serde_json::from_value(value.clone())?;
            return Ok(SessionAdmission::RuntimeActionResult(payload));
        }
        "authorization-callback" => {
            #[derive(serde::Deserialize)]
            struct AuthorizationCallbackPayload {
                payloads: Vec<adam_protocol::DeliverPayload>,
            }
            let payload: AuthorizationCallbackPayload = serde_json::from_value(value.clone())?;
            input.queue.enqueue_authorization(&payload.payloads);
            return Ok(SessionAdmission::Consumed);
        }
        "subagent-interaction" => {
            let payload: adam_protocol::SubagentInteractionHookPayload =
                serde_json::from_value(value.clone())?;
            if payload.is_valid()
                && input.children.accepts_proxy_payload(
                    input.cursor.session_state(),
                    &payload.call_id,
                    &payload.subagent_name,
                    &payload.child_session_id,
                )
            {
                let transition = input
                    .children
                    .proxy_subagent_interaction(
                        input.cursor.serialized_context(),
                        input.cursor.session_state(),
                        &payload,
                        None,
                        None,
                    )
                    .await?;
                input.cursor.apply(&transition).await?;
            }
            return Ok(SessionAdmission::Consumed);
        }
        "subagent-input-request" => {
            let payload: SubagentInputRequestHookPayload = serde_json::from_value(value.clone())?;
            if input.children.accepts_proxy_payload(
                input.cursor.session_state(),
                &payload.call_id,
                &payload.subagent_name,
                &payload.child_session_id,
            ) {
                let transition = input
                    .children
                    .proxy_subagent_input_request(
                        input.cursor.serialized_context(),
                        input.cursor.session_state(),
                        &payload,
                        None,
                    )
                    .await?;
                input.cursor.apply(&transition).await?;
                let durable = input.cursor.session_state().session().clone();
                let state = adam_harness::clear_context::remember_proxy_coordinates(
                    durable.state.as_ref(),
                    &payload
                        .event
                        .requests
                        .iter()
                        .map(|r| r.request_id.clone())
                        .collect::<Vec<_>>(),
                    adam_harness::pending_input_batches::PendingInputBatchEvent {
                        sequence: payload.event.sequence,
                        step_index: payload.event.step_index,
                        turn_id: payload.event.turn_id.clone(),
                    },
                )?;
                let native = adam_harness::types::HarnessSession {
                    session_id: durable.session_id.clone(),
                    state,
                    ..Default::default()
                };
                let state = adam_harness::prompt_selection::record_proxy_requests(
                    &native,
                    &payload.event.requests,
                    adam_harness::pending_input_batches::PendingInputBatchEvent {
                        sequence: payload.event.sequence,
                        step_index: payload.event.step_index,
                        turn_id: payload.event.turn_id.clone(),
                    },
                )
                .unwrap_or(native)
                .state;
                let next = crate::durable_session_store::replace_durable_session_snapshot(
                    input.cursor.session_state(),
                    &crate::durable_session_store::DurableSession { state, ..durable },
                );
                input
                    .cursor
                    .apply(&crate::child_session_runtime::SessionStateTransition {
                        serialized_context: None,
                        session_state: Some(next),
                    })
                    .await?;
            }
            return Ok(SessionAdmission::Consumed);
        }
        "subagent-authorization-event" => {
            let payload: SubagentAuthorizationEventHookPayload =
                serde_json::from_value(value.clone())?;
            if input.children.accepts_proxy_payload(
                input.cursor.session_state(),
                &payload.call_id,
                &payload.subagent_name,
                &payload.child_session_id,
            ) {
                let transition = input
                    .children
                    .proxy_subagent_authorization_event(
                        input.cursor.serialized_context(),
                        input.cursor.session_state(),
                        &payload,
                    )
                    .await?;
                input.cursor.apply(&transition).await?;
            }
            return Ok(SessionAdmission::Consumed);
        }
        "allowance-top-up-request" => {
            // A legacy funding request has no valid grant authority under callback policies.
            return Err(crate::error::SessionError::UnsupportedCheckpoint);
        }
        _ if is_workflow_message(value) => {
            let message: WorkflowToolRunMessage = serde_json::from_value(value.clone())?;
            return Ok(SessionAdmission::Workflow(message));
        }
        _ => {}
    }

    let command = match decode_session_inbox_payload(value) {
        Ok(command) => command,
        Err(error) => {
            report_dropped_wire_payload("session-inbox", &error.0);
            return Ok(SessionAdmission::Consumed);
        }
    };

    Ok(match command {
        DecodedSessionInbox::Deliver(delivery) => match input.queue.enqueue_delivery(delivery) {
            None => SessionAdmission::Consumed,
            Some(admission) => SessionAdmission::Delivery(admission),
        },
        DecodedSessionInbox::Clear => {
            input.queue.enqueue_control(SessionControl::Clear);
            crate::tasks::parent::hitl_proxy_steps::withdraw_clear_interactions(
                input.ctx,
                input.cursor,
            )
            .await?;
            crate::cancel_indexed_session_tasks_step::cancel_session_work_for_clear(
                input.ctx,
                input.cursor,
                input.children,
            )
            .await?;
            input
                .queue
                .discard_cleared_task_notifications(input.cursor.session_state().session_state())?;
            SessionAdmission::Cancel(CancelCommand::default())
        }
        DecodedSessionInbox::Compact => {
            input.queue.enqueue_control(SessionControl::Compact);
            SessionAdmission::Consumed
        }
        DecodedSessionInbox::SessionTimeout(payload) => {
            // A predecessor's timer may fire after a takeover; only this owner's deadline counts.
            if payload.owner_run_id == input.owner_run_id {
                input.queue.enqueue_control(SessionControl::Expired);
            }
            SessionAdmission::Consumed
        }
        DecodedSessionInbox::Reset(_) => {
            input.queue.enqueue_control(SessionControl::Reset);
            SessionAdmission::Cancel(CancelCommand::default())
        }
        DecodedSessionInbox::Cancel(command) => SessionAdmission::Cancel(command),
    })
}

/// Applies accepted cancellation effects after the active-turn guard passes.
pub async fn apply_session_cancellation(
    command: &CancelCommand,
    input: &mut AdmissionInput<'_>,
) -> SessionResult<()> {
    if command.tasks == Some(true) {
        crate::cancel_indexed_session_tasks_step::cancel_all_indexed_session_tasks(
            input.ctx,
            input.cursor,
            input.children,
        )
        .await?;
        input
            .queue
            .discard_stale_notifications(input.cursor.session_state().session_state());
    }
    if let Some(task_id) = &command.task_id {
        input.queue.cancel_task(task_id);
    }
    Ok(())
}

/// A cancellation targets this turn when it names no turn or names exactly this one.
pub fn cancels_turn(payload: &SessionInboxPayload, expected_turn_id: &str) -> bool {
    match payload_kind(payload) {
        "reset" | "clear" => true,
        "cancel" => payload
            .get("turnId")
            .and_then(adam_protocol::JsonValue::as_str)
            .is_none_or(|turn_id| turn_id == expected_turn_id),
        _ => false,
    }
}

/// The no-op container used by admission paths that never read authored context.
pub fn empty_admission_context() -> ContextContainer {
    ContextContainer::new()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_cancel_without_a_turn_id_targets_the_active_turn() {
        assert!(cancels_turn(&json!({ "kind": "cancel" }), "turn_1"));
        assert!(cancels_turn(
            &json!({ "kind": "cancel", "turnId": "turn_1" }),
            "turn_1"
        ));
        assert!(!cancels_turn(
            &json!({ "kind": "cancel", "turnId": "turn_0" }),
            "turn_1"
        ));
        assert!(cancels_turn(&json!({ "kind": "reset" }), "turn_1"));
        assert!(!cancels_turn(&json!({ "kind": "deliver" }), "turn_1"));
    }
}
