//! Current retirement follows actual native cancellation settlement, never its control receipt.
use super::delivery_publication::{fact, publish as publish_facts, step_error};
use super::delivery_state::{DeliveryState, invalid, relay_owner_turn};
use crate::durable_session_store::{DurableSessionState, read_durable_session};
use crate::error::SessionResult;
use adam_protocol::JsonValue;
use adam_workflow::WorkflowCtx;
use adam_workflow::store::{SessionCompletedSource, SessionTerminalDelta, SessionTerminalTurn};

pub(crate) async fn publish(
    workflow: &WorkflowCtx,
    source: SessionCompletedSource,
) -> SessionResult<()> {
    workflow
        .step("publishCancelledSessionTurn", serde_json::to_value(source)?, |step, input| async move {
            let result = async {
                let source: SessionCompletedSource = serde_json::from_value(input.clone())?;
                // The current state leaves finished steps out, so the settlement is named here.
                let settlement = std::slice::from_ref(&source.step_id);
                let state = DeliveryState::load_selected(step.engine.store(), &step.run_id, settlement, false)
                    .await?.ok_or_else(|| invalid())?;
                state.verify_completed(&source)?;
                if !state.steps.iter().any(|s| s.step_id == source.step_id && s.step_name == "settleCancelledTurn") {
                    return Err(invalid());
                }
                // Older completed native settlements have no recorded owner; do not backfill it.
                let Some(native) = source.output.get("nativeTurnId").and_then(JsonValue::as_str).filter(|s| !s.is_empty()) else {
                    return Ok(());
                };
                let before: DurableSessionState = serde_json::from_value(source.input["sessionState"].clone())?;
                let after: DurableSessionState = serde_json::from_value(source.output["sessionState"].clone())?;
                let before_session = read_durable_session(&before)?;
                let after_session = read_durable_session(&after)?;
                if before.session_id != after.session_id
                    || adam_harness::coordination::get_pending_coordination_batch(after_session.state.as_ref()).is_some()
                    || !adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs(after_session.state.as_ref(), Some(native))
                        .map_err(|e| crate::error::SessionError::message(e.to_string()))?.is_empty()
                {
                    return Err(invalid());
                }
                let owned = before.emission_state.turn_id == native
                    || source.input.get("heldSignInTurnId").and_then(JsonValue::as_str) == Some(native)
                    || adam_harness::coordination::get_pending_coordination_batch(before_session.state.as_ref()).is_some_and(|b| b.event.turn_id == native)
                    || !adam_tasks::workflow_tool_runs::get_blocking_workflow_tool_runs(before_session.state.as_ref(), Some(native))
                        .map_err(|e| crate::error::SessionError::message(e.to_string()))?.is_empty();
                if !owned { return Err(invalid()); }
                let Some(turn) = relay_owner_turn(&state, native)? else { return Ok(()); };
                if !state.terminal.turns.iter().any(|t| t.turn_id == turn && !t.settled) {
                    return Ok(());
                }
                let mut delta = SessionTerminalDelta::default();
                let mut facts = Vec::new();
                for interaction in state.terminal.interactions.iter().filter(|i| i.turn_id == turn && i.task_id.is_none() && !i.settled) {
                    // Background task mirrors keep their independently recorded native owner.
                    if super::task_interactions::interaction_owner(&state, &interaction.interaction_id)?.is_some() {
                        continue;
                    }
                    facts.push(fact("interaction.settled", serde_json::json!({"interactionId":interaction.interaction_id,"outcome":"withdrawn"}), Some(&turn))?);
                    delta.interactions.push(adam_workflow::store::SessionTerminalInteraction { settled: true, ..interaction.clone() });
                }
                facts.push(fact("turn.settled", serde_json::json!({"turnId":turn,"outcome":"cancelled","reply":[]}), Some(&turn))?);
                delta.turns.push(SessionTerminalTurn { turn_id: turn, settled: true });
                publish_facts(&step, &input, 0, delta, facts, vec![source]).await?.ok_or_else(|| invalid())?;
                Ok(())
            }.await;
            result.map(|()| JsonValue::Null).map_err(step_error)
        }).await?;
    Ok(())
}
