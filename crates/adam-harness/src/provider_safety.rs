//! `harness/provider-safety.ts`.

use adam_context::keys::RuntimeModelReference;
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext};
use serde_json::json;
use sha2::{Digest, Sha256};

/// `invocationOwnerKey`: a stable digest of the principal identity, never the raw principal.
pub fn invocation_owner_key(auth: Option<&SessionAuthContext>) -> String {
    let identity: Vec<String> = match auth {
        None => vec!["anonymous".into()],
        Some(auth) => vec![
            auth.authenticator.clone(),
            auth.issuer.clone().unwrap_or_default(),
            auth.principal_type.clone(),
            auth.principal_id.clone(),
            auth.subject.clone().unwrap_or_default(),
        ],
    };
    let serialized = serde_json::to_string(&identity).expect("serializes");
    hex::encode(Sha256::digest(serialized.as_bytes()))
}

/// Recursively merges plain objects: nested objects merge, everything else from `overrides`
/// replaces the base value (`mergeObjects`).
pub fn merge_objects(base: &JsonObject, overrides: Option<&JsonObject>) -> JsonObject {
    let mut merged = base.clone();
    if let Some(overrides) = overrides {
        for (key, override_value) in overrides {
            let merged_value = match (base.get(key), override_value) {
                (Some(JsonValue::Object(base_value)), JsonValue::Object(override_value)) => {
                    JsonValue::Object(merge_objects(base_value, Some(override_value)))
                }
                _ => override_value.clone(),
            };
            merged.insert(key.clone(), merged_value);
        }
    }
    merged
}

/// Adds a provider-specific end-user safety identifier without disclosing the raw principal.
/// Authored provider options take precedence over the default.
pub fn merge_provider_safety_identifier(
    model_reference: &RuntimeModelReference,
    provider_options: Option<&JsonObject>,
    auth: Option<&SessionAuthContext>,
) -> Option<JsonObject> {
    let Some(auth) = auth else {
        return provider_options.cloned();
    };
    let owner_key = invocation_owner_key(Some(auth));
    let provider = model_reference
        .id()
        .split('/')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let defaults = match provider.as_str() {
        "openai" => json!({ "openai": { "safetyIdentifier": owner_key } }),
        "anthropic" => json!({ "anthropic": { "metadata": { "userId": owner_key } } }),
        _ => return provider_options.cloned(),
    };
    let defaults = defaults.as_object().cloned().unwrap_or_default();
    Some(merge_objects(&defaults, provider_options))
}

/// The authored provider options of a model reference flattened into the harness shape.
pub fn reference_provider_options(model_reference: &RuntimeModelReference) -> Option<JsonObject> {
    model_reference
        .model
        .provider_options
        .as_ref()
        .map(|options| {
            options
                .iter()
                .map(|(key, value)| (key.clone(), JsonValue::Object(value.clone())))
                .collect()
        })
}
