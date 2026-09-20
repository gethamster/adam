//! Effective model precedence (`context/effective-model.ts`): step > turn > session > static.

use crate::error::{ContextError, ContextResult};
use crate::key::{ContextReader, ContextReaderExt};
use crate::keys::{
    LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY, LiveDynamicModelSelection,
    SESSION_DYNAMIC_MODEL_REFERENCE_KEY, STATIC_MODEL_REFERENCE_KEY,
    TURN_DYNAMIC_MODEL_REFERENCE_KEY,
};

/// Returns the model selection in effect, or `None` for a dynamic-only agent without a selection.
pub fn get_effective_model_selection(
    ctx: &(impl ContextReader + ?Sized),
) -> ContextResult<Option<LiveDynamicModelSelection>> {
    if let Some(Some(step)) = ctx.get(&LIVE_STEP_DYNAMIC_MODEL_SELECTION_KEY) {
        return Ok(Some(step.clone()));
    }
    if let Some(Some(turn)) = ctx.get(&TURN_DYNAMIC_MODEL_REFERENCE_KEY) {
        return Ok(Some(LiveDynamicModelSelection {
            model: None,
            reference: turn.clone(),
        }));
    }
    if let Some(Some(session)) = ctx.get(&SESSION_DYNAMIC_MODEL_REFERENCE_KEY) {
        return Ok(Some(LiveDynamicModelSelection {
            model: None,
            reference: session.clone(),
        }));
    }
    match ctx.get(&STATIC_MODEL_REFERENCE_KEY) {
        None => Err(ContextError::new(
            "Effective model resolution requires initialized static model state.",
        )),
        Some(None) => Ok(None),
        Some(Some(static_model)) => Ok(Some(LiveDynamicModelSelection {
            model: None,
            reference: static_model.clone(),
        })),
    }
}
