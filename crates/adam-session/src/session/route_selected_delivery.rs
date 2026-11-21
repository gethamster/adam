//! Routing one selected delivery exactly once (`execution/session/route-selected-delivery.ts`).

use crate::child_session_runtime::{ChildSessionRuntime, RoutedDelivery};
use crate::error::SessionResult;
use crate::session::input_queue::TurnSelection;
use crate::session::state_cursor::SessionStateCursor;

/// What a routed selection left for the parent.
#[derive(Clone, Debug, PartialEq)]
pub enum RoutedTurnSelection {
    CancelTurn,
    Consumed,
    Turn(TurnSelection),
}

/// Routes one selected delivery to its descendants, independent of active/parked mode.
pub async fn route_selected_delivery(
    mut selection: TurnSelection,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
) -> SessionResult<RoutedTurnSelection> {
    // A background task run's envelope (agent requests, terminal views) is the parent's own
    // work and never reaches a child or a turn.
    let delivery = crate::session_workflow_tool_run::route_task_envelope(
        cursor,
        children,
        selection.delivery.clone(),
    )
    .await?;
    if delivery.payloads.is_empty() {
        return Ok(RoutedTurnSelection::Consumed);
    }
    let publication = cursor.event_publication();
    let routed = children
        .route_deliver_to_children(
            cursor.serialized_context(),
            cursor.session_state(),
            delivery,
            &selection.receipt_evidence,
            publication.clone(),
        )
        .await?;
    cursor.apply(routed.transition()).await?;
    if let Some(source) = publication.completed_relay_source() {
        cursor.publish_completed_relay_answers(source).await?;
    }
    Ok(match routed {
        RoutedDelivery::CancelTurn { .. } => RoutedTurnSelection::CancelTurn,
        RoutedDelivery::Remainder { remainder, .. } => match remainder {
            None => RoutedTurnSelection::Consumed,
            Some(delivery) => {
                selection.delivery_origins = super::delivery_state::route_origins(
                    &selection.delivery_origins,
                    publication.remainder_indices().as_deref(),
                )?;
                RoutedTurnSelection::Turn(TurnSelection {
                    delivery,
                    ..selection
                })
            }
        },
    })
}
