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
    selection: TurnSelection,
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
) -> SessionResult<RoutedTurnSelection> {
    let routed = children
        .route_deliver_to_children(
            cursor.serialized_context(),
            cursor.session_state(),
            selection.delivery.clone(),
        )
        .await?;
    cursor.apply(routed.transition()).await?;
    Ok(match routed {
        RoutedDelivery::CancelTurn { .. } => RoutedTurnSelection::CancelTurn,
        RoutedDelivery::Remainder { remainder, .. } => match remainder {
            None => RoutedTurnSelection::Consumed,
            Some(delivery) => RoutedTurnSelection::Turn(TurnSelection {
                delivery,
                ..selection
            }),
        },
    })
}
