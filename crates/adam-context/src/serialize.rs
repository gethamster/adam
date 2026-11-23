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
    if data.contains_key(BUNDLE_CONTEXT_KEY_NAME)
        || data
            .keys()
            .any(|name| name.starts_with(crate::state::MOUNTED_STATE_PREFIX))
    {
        data.insert(crate::state_layout::STATE_LAYOUT_KEY.into(), 1.into());
    }
    Ok(data)
}

/// Deserializes a plain JSON record into a fresh context container.
///
/// The compiled bundle loads first to establish current mount ownership. Legacy authored state
/// adopts a unique current mount; removed authored keys warn and drop. Incompatible layouts and
/// unknown framework or mounted keys fail instead of losing state silently.
pub async fn deserialize_context(mut data: JsonObject) -> ContextResult<ContextContainer> {
    crate::state_layout::validate_marker(&data)?;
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
        let mounts = key
            .state_mounts(value.as_ref())
            .map_err(|error| ContextError::new(error.to_string()))?;
        if !data.contains_key(crate::state_layout::STATE_LAYOUT_KEY) {
            data = crate::state_layout::adopt_legacy(data, &mounts)?;
        }
        crate::state_layout::validate_mounted_owners(&data, &mounts)?;
        ctx.set_erased(BUNDLE_CONTEXT_KEY_NAME, value);
    }

    for (name, raw) in data {
        if name == BUNDLE_CONTEXT_KEY_NAME || name == crate::state_layout::STATE_LAYOUT_KEY {
            continue;
        }
        let Some(key) = resolve_key(&name) else {
            if name.starts_with(crate::state::MOUNTED_STATE_PREFIX) || name.starts_with("eve.") {
                return Err(crate::state_layout::incompatible(Some(&name)));
            }
            // Removed authored state has no current owner.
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
