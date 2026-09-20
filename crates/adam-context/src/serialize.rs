//! Serialization of the durable context at step boundaries (`context/serialize.ts`).

use adam_protocol::JsonObject;

use crate::container::ContextContainer;
use crate::error::{ContextError, ContextResult};
use crate::key::resolve_key;
use crate::key_names::BUNDLE_CONTEXT_KEY_NAME;

/// Serializes every durable value in the context to a plain JSON record.
///
/// Keys with a codec are run through it; keys without one are stored as their JSON form. Entries
/// whose key is not registered are skipped, as eve's `entries()` drops them.
pub fn serialize_context(ctx: &ContextContainer) -> ContextResult<JsonObject> {
    let mut data = JsonObject::new();
    for (name, value) in ctx.entries() {
        let Some(key) = resolve_key(name) else {
            continue;
        };
        match key.serialize_value(value.as_ref()) {
            Ok(serialized) => {
                data.insert(name.to_string(), serialized);
            }
            Err(error) => {
                // Name the offending key before it surfaces as an opaque failure inside the workflow engine.
                tracing::error!(key = name, error = %error, "failed to serialize context key");
                return Err(ContextError::new(error.to_string()));
            }
        }
    }
    Ok(data)
}

/// Deserializes a plain JSON record into a fresh context container.
///
/// Each entry is matched to a registered key by name. Unknown entries (no registered key) are
/// dropped with a warning. The compiled bundle slot is hydrated first so later codecs can read it.
pub async fn deserialize_context(data: JsonObject) -> ContextResult<ContextContainer> {
    let mut ctx = ContextContainer::new();

    if let Some(serialized_bundle) = data.get(BUNDLE_CONTEXT_KEY_NAME) {
        let key = resolve_key(BUNDLE_CONTEXT_KEY_NAME).filter(|key| key.has_codec());
        let Some(key) = key else {
            return Err(ContextError::new(format!(
                "Context key \"{BUNDLE_CONTEXT_KEY_NAME}\" is missing a codec."
            )));
        };
        let value = key
            .deserialize_value(serialized_bundle.clone(), &ctx)
            .await
            .map_err(|error| ContextError::new(error.to_string()))?;
        ctx.set_erased(BUNDLE_CONTEXT_KEY_NAME, value);
    }

    for (name, raw) in data {
        if name == BUNDLE_CONTEXT_KEY_NAME {
            continue;
        }
        let Some(key) = resolve_key(&name) else {
            // Unregistered key (e.g. renamed): dropping it silently loses data, so warn.
            tracing::warn!(key = %name, "dropping unknown context key during deserialization");
            continue;
        };
        match key.deserialize_value(raw, &ctx).await {
            Ok(value) => ctx.set_erased(&name, value),
            Err(error) => {
                tracing::error!(key = %name, error = %error, "failed to deserialize context key");
                return Err(ContextError::new(error.to_string()));
            }
        }
    }
    Ok(ctx)
}
