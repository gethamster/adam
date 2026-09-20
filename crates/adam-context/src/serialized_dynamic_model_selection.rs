//! `context/serialized-dynamic-model-selection.ts`.

use adam_protocol::JsonObject;

use crate::keys::SESSION_DYNAMIC_MODEL_REFERENCE_KEY;

/// Keeps a completed session-scoped model selection when its turn is cancelled.
pub fn preserve_serialized_session_dynamic_model_selection(
    original: &JsonObject,
    interrupted: &JsonObject,
) -> JsonObject {
    match interrupted.get(SESSION_DYNAMIC_MODEL_REFERENCE_KEY.name()) {
        None => original.clone(),
        Some(selection) => {
            let mut next = original.clone();
            next.insert(
                SESSION_DYNAMIC_MODEL_REFERENCE_KEY.name().to_string(),
                selection.clone(),
            );
            next
        }
    }
}
